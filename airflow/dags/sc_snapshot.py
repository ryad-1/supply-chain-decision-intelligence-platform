"""Small read-only source collector. Only its reporting tables are updated."""
import json
import os
import subprocess
from datetime import datetime, timezone
from urllib.request import Request, urlopen


def run(*args, data=None):
    return subprocess.run(args, input=data, stdout=subprocess.PIPE, text=True,
                          encoding="utf8", check=True, timeout=110).stdout


def query(sql):
    return run("docker","exec","-i","supply-chain-postgres","sh","-c",
               'psql -XAtq -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"',
               data=sql).strip()


# Read the active Parquet files for the simple, non-partitioned v1 Delta tables.
# Refuse gaps or deletion vectors rather than silently reading stale data.
LAKE = """
import sys,json,shutil
from pathlib import Path
from urllib.parse import unquote
import pyarrow.parquet as pq
import pandas as pd

def delta(name,columns):
    root = Path('data') / name
    log = root / '_delta_log'
    live = set()
    for i, file in enumerate(sorted(log.glob('[0-9]*.json'))):
        if int(file.stem)!=i: raise RuntimeError('Delta history incomplete '+name)
        for line in file.open():
            action=json.loads(line)
            if action.get('protocol',{}).get('minReaderVersion',1)>1:
                raise RuntimeError('Use a native Delta reader for '+name)
            if 'remove' in action: live.discard(action['remove']['path'])
            if 'add' in action:
                a=action['add']
                if a.get('deletionVector') or a.get('partitionValues'): raise RuntimeError(name)
                live.add(a['path'])
    if not live: raise RuntimeError(name)
    return pq.read_table([str(root/unquote(p)) for p in sorted(live)],columns=columns.split()).to_pandas()

if sys.argv[1]=='orders':
    orders=delta('gold/facts/fact_orders','customer_id order_status order_purchase_timestamp delivery_days estimated_delivery_days seller_preparation_days transport_days is_late total_product_value average_review_score')
    states=delta('gold/dimensions/dim_customer','customer_id customer_state')
    orders=orders.merge(states,how='left',on='customer_id',validate='many_to_one')
    orders.drop(columns='customer_id').to_csv(sys.stdout,index=False,lineterminator=chr(10))
    sys.exit()

result={}
e=delta('silver/streaming/orders_events','timestamp event_time event_type _silver_timestamp partition offset')
e.columns=['received','business_time','event_type','part_processed','part','position']
e['latency']=(e.part_processed-e.received).dt.total_seconds()
result['events']=json.loads(e.to_json(orient='records',date_format='iso'))
result['disk']=shutil.disk_usage('data')._asdict()
rules=[]
for f in Path('data/quality_reports').glob('**/*_final.json'):
    doc=json.loads(f.read_text())
    if not doc.get('meta',{}).get('validation_time'): continue
    for i,row in enumerate(doc['results']):
        c=row['expectation_config']
        rules.append(dict(checked=doc['meta']['validation_time'],dataset='orders_events' if f.parent.name=='streaming' else f.stem[:-6],
          rule=c['type'],field=c['kwargs'].get('column','*'),passed=row['success'],
          errors=row['result'].get('unexpected_count'),rule_index=i))
result['rules']=rules
offsets=[]
for f in Path('data/checkpoints/bronze/orders_events/offsets').glob('[0-9]*'):
    if not f.name.isdigit() or not (f.parent.parent/'commits'/f.name).exists(): continue
    lines=f.read_text().splitlines()
    for p,n in json.loads(lines[-1])['orders.events'].items():
        offsets.append(dict(batch=int(f.name),part=int(p),position=n,ts=json.loads(lines[1])['batchTimestampMs']))
result['offsets']=offsets
print(json.dumps(result))
"""

META = """
import sqlite3,json
db=sqlite3.connect('file:/opt/airflow/airflow.db?mode=ro',uri=True)
db.row_factory=sqlite3.Row
print(json.dumps([dict(r) for r in db.execute('select dag_id,run_id,state,start_date,end_date from dag_run order by start_date desc limit 500')]))
"""


def registry(local):
    host="127.0.0.1:5001" if local else "mlflow:5000"
    def get(path, data=None):
        req=Request("http://"+host+"/api/2.0/mlflow/"+path,
                    data=json.dumps(data).encode() if data else None,
                    headers={"Content-Type":"application/json"})
        with urlopen(req,timeout=10) as response:
            return json.load(response)
    versions=get("model-versions/search?max_results=1000").get("model_versions",[])
    by_run={v["run_id"]:v for v in versions if v["name"].startswith("supply_chain_")}
    rows=[]
    for name in ["Delay-Classification","Delivery-Regression","Demand-Forecasting"]:
        eid=get("experiments/get-by-name?experiment_name=SupplyChain-"+name)["experiment"]["experiment_id"]
        for r in get("runs/search",dict(experiment_ids=[eid],max_results=500)).get("runs",[]):
            info=r["info"]
            ver=by_run.get(info["run_id"],{})
            def pairs(k):
                return {v["key"]:v["value"] for v in r["data"].get(k,[])}
            rows.append(dict(model=name,run_id=info["run_id"],version=ver.get("version"),
                started=info["start_time"],ended=info.get("end_time"),status=info["status"],
                metrics=pairs("metrics"),params=pairs("params")))
    return rows


def publish_orders():
    data=run("docker","exec","-i","supply-chain-spark","python","-","orders",data=LAKE)
    query("""BEGIN;
    CREATE TABLE IF NOT EXISTS analytics.sc_orders (
       order_status text, order_purchase_timestamp timestamptz, delivery_days float8,
       estimated_delivery_days float8,seller_preparation_days float8,transport_days float8,
       is_late numeric,total_product_value numeric,average_review_score float8,customer_state text);
    CREATE TEMP TABLE new_orders (LIKE analytics.sc_orders);
    COPY new_orders FROM STDIN CSV HEADER;
    """+data+"""\\.
    DO $$ BEGIN IF NOT EXISTS (
      SELECT 1 FROM analytics.logistics_kpis WHERE total_orders=(SELECT count(*) FROM new_orders)
      AND total_product_value=(SELECT sum(total_product_value) FROM new_orders)
      AND late_orders=(SELECT sum(is_late) FROM new_orders))
      THEN RAISE EXCEPTION 'Snapshot does not match serving layer'; END IF; END $$;
    DELETE FROM analytics.sc_orders;
    INSERT INTO analytics.sc_orders SELECT * FROM new_orders;
    GRANT SELECT ON analytics.sc_orders TO superset_reader;
    CREATE TABLE IF NOT EXISTS monitoring.sc_order_version (id int primary key, published timestamptz);
    INSERT INTO monitoring.sc_order_version SELECT 1,max(_published_at) FROM analytics.logistics_kpis
    ON CONFLICT(id) DO UPDATE SET published=excluded.published;
    COMMIT;""")


def collect(local=False):
    services=["airflow","kafka","postgres","spark","nifi","superset","mlflow","grafana"]
    names=["supply-chain-"+s for s in services]
    state=run("docker","inspect","--format","{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}}",*names).splitlines()
    samples=run("docker","stats","--no-stream","--format","{{.Name}} {{.CPUPerc}} {{.MemPerc}}",*names)
    stats={n:(float(c[:-1]),float(m[:-1])) for n,c,m in (line.split() for line in samples.splitlines()) if c.endswith('%') and m.endswith('%')}
    services_rows=[]
    for s,n,v in zip(services,names,state):
        cpu,mem=stats.get(n,(None,None))
        services_rows.append(dict(service=s,state=v.strip(),cpu=cpu,ram=mem))
    payload=dict(services=services_rows,dag=json.loads(run("docker","exec","-i","supply-chain-airflow","python","-",data=META)))
    if state[6].startswith("running"):
        payload['runs']=registry(local)
    if state[3].startswith("running"):
        payload.update(json.loads(run("docker","exec","-i","supply-chain-spark","python","-","metrics",data=LAKE)))
        if not local and query("SELECT to_regclass('monitoring.sc_order_version') IS NOT NULL")=="t":
            changed=query("""SELECT max(_published_at) IS DISTINCT FROM
                    (SELECT published FROM monitoring.sc_order_version WHERE id=1)
                    FROM analytics.logistics_kpis""")
            if changed=="t":
                publish_orders()
    # Encode the payload as hex to keep all source values outside SQL syntax.
    blob=json.dumps(payload,allow_nan=False).encode().hex()
    query(f"""BEGIN;
    CREATE TABLE IF NOT EXISTS monitoring.sc_state(id int primary key, sampled timestamptz, doc jsonb);
    CREATE TABLE IF NOT EXISTS monitoring.sc_resources(sampled timestamptz, service text,state text,cpu float8,ram float8,disk_pct float8);
    INSERT INTO monitoring.sc_state VALUES(1,now(),convert_from(decode('{blob}','hex'),'UTF8')::jsonb)
    ON CONFLICT(id) DO UPDATE SET sampled=now(),doc=sc_state.doc || excluded.doc;
    INSERT INTO monitoring.sc_resources
    SELECT sampled,s.*,100*(doc#>>'{{disk,used}}')::float8/nullif((doc#>>'{{disk,total}}')::float8,0)
    FROM monitoring.sc_state,jsonb_to_recordset(doc->'services') s(service text,state text,cpu float8,ram float8);
    GRANT SELECT ON monitoring.sc_resources TO sc_monitor;
    COMMIT;""")


if __name__ == "__main__":
    import sys
    if "--orders" in sys.argv:
        publish_orders()
    collect(True)
else:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
    with DAG("sc_observability",start_date=datetime(2026,1,1,tzinfo=timezone.utc),
             schedule="*/10 * * * *",catchup=False,max_active_runs=1,
             is_paused_upon_creation=True,tags=["monitoring"]) as dag:
        PythonOperator(task_id="snapshot",python_callable=collect)
