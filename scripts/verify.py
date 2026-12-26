"""Verify live PostgreSQL contracts, Grafana panels and latest MLflow runs."""
import base64
import json
import subprocess
from pathlib import Path
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]


def get(url, data=None, headers=None):
    req = Request(url, data=None if data is None else json.dumps(data).encode(),
                  headers={"Content-Type": "application/json", **(headers or {})})
    with urlopen(req, timeout=30) as r:
        return json.load(r)


def sql(query, database=None):
    cmd = ['docker','exec','-i','supply-chain-postgres','sh','-c',
           'psql -qtAX -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d ' +
           ('"$POSTGRES_DB"' if database is None else '"$1"'), 'sh']
    if database:
        cmd.append(database)
    return subprocess.check_output(cmd, input=query, text=True).strip()


def serving():
    tables = json.loads((ROOT/"config/serving/gold_tables.json").read_text())
    for t in tables.values():
        print(t, sql(f"SELECT count(*) FROM {t}"))
    checks = sql("""
    SELECT k.total_orders = 99441,
           k.total_orders = (SELECT silver FROM monitoring.quality WHERE dataset='orders'),
           k.total_orders = (SELECT sum(order_count) FROM analytics.daily_demand),
           k.total_orders = (SELECT sum(total_orders) FROM analytics.regional_performance),
           k.total_orders = (SELECT total_orders FROM analytics.cube_logistics WHERE grouping_level=7),
           k.late_orders = (SELECT sum(late_orders) FROM analytics.regional_performance),
           k.total_product_value = (SELECT total_product_value FROM analytics.cube_sales WHERE grouping_level=15),
           (SELECT count(*) = 7 AND count(distinct forecast_date)=7 FROM predictions.demand_forecasts),
           (SELECT count(*)=10 AND bool_and(passed AND bronze=silver+duplicates+rejected)
            FROM monitoring.quality),
           (SELECT sum(events) FROM monitoring.event_flow) =
           (SELECT silver FROM monitoring.quality WHERE dataset='orders_events'),
           (SELECT sum(events) FROM monitoring.event_flow WHERE event_type='ORDER_CREATED') =
           (SELECT sum(event_count) FROM monitoring.stream_metrics),
           (SELECT count(*) FROM intelligence.detected_anomalies) =
           (SELECT count(*) FROM monitoring.stream_metrics WHERE is_anomaly),
           NOT EXISTS (SELECT FROM predictions.delay_predictions FULL JOIN predictions.delivery_predictions
                       USING(order_id) WHERE predicted_delivery_days IS NULL OR late_probability IS NULL)
    FROM analytics.logistics_kpis k;
    """)
    if checks.split("|") != ["t"]*13:
        raise ValueError(checks)
    print("PostgreSQL OK", sql("SELECT * FROM analytics.logistics_kpis"))
    print(sql("SELECT * FROM monitoring.quality ORDER BY dataset"))
    print(sql("SELECT count(*), sum(event_count), max(window_end) FROM monitoring.stream_metrics"))
    privilege_errors = sql("""
    SELECT count(*) FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid
    CROSS JOIN (VALUES ('superset_reader'),('sc_monitor'),('grafana_reader')) AS r(reader)
    WHERE c.relkind='r' AND n.nspname IN ('analytics','monitoring','predictions','intelligence')
    AND (has_table_privilege(reader,c.oid,'UPDATE,INSERT,DELETE,TRUNCATE')
         OR has_schema_privilege(reader,n.oid,'CREATE')
         OR (reader='superset_reader' AND n.nspname<>'monitoring'
             AND NOT has_table_privilege(reader,c.oid,'SELECT'))
         OR (reader='sc_monitor' AND n.nspname='monitoring'
             AND NOT has_table_privilege(reader,c.oid,'SELECT')))
    """)
    if privilege_errors != "0":
        raise ValueError("Reader permissions")
    print("Reader permissions OK")


def grafana():
    password = next(v.split("=",1)[1] for v in (ROOT/".env").read_text().splitlines()
                    if v.startswith("SC_GRAFANA_ADMIN_PASSWORD=") and v.split("=",1)[1])
    auth = base64.b64encode(("admin:"+password).encode()).decode()

    def api(path, data=None):
        return get("http://127.0.0.1:3011/api/"+path,data,{"Authorization":"Basic "+auth})

    print("Grafana", api("datasources/uid/scpg/health")["status"])
    for uid in ("sc-health","sc-stream"):
        dash = api("dashboards/uid/"+uid)["dashboard"]
        for panel in dash["panels"]:
            response = api("ds/query", {"from":"now-7d","to":"now","queries":panel["targets"]})
            result = response["results"]["A"]
            if result.get("error") or not result["frames"]:
                raise ValueError(panel["title"],result.get("error"))
            values = result["frames"][0]["data"]["values"]
            print(uid, panel["title"], values[0][0] if panel["type"]=="stat" else len(values[0]))
    rules = api("prometheus/grafana/api/v1/rules")["data"]["groups"]
    actual = {r["name"]: (r["health"],r["state"]) for g in rules for r in g["rules"]}
    print("Alerts",actual)
    if len(actual)<5 or any(h!="ok" for h,s in actual.values()):
        raise RuntimeError("Check Grafana alert evaluation")


def mlflow():
    for experiment,table in (("Delay-Classification","delay_predictions"),
                             ("Delivery-Regression","delivery_predictions"),
                             ("Demand-Forecasting","demand_forecasts")):
        api = "http://127.0.0.1:5001/api/2.0/mlflow/"
        eid = get(api+"experiments/get-by-name?experiment_name=SupplyChain-"+experiment)["experiment"]["experiment_id"]
        run = get(api+"runs/search",dict(experiment_ids=[eid],max_results=1,
                  order_by=["attributes.start_time DESC"]))["runs"][0]
        print(experiment,run["info"]["run_id"],run["info"]["status"])
        print({m["key"]:round(m["value"],5) for m in run["data"]["metrics"]})
        if run["info"]["status"]!="FINISHED":
            raise ValueError(experiment)
        if sql(f"SELECT DISTINCT model_run_id FROM predictions.{table}") != run["info"]["run_id"]:
            raise ValueError(f"Publication does not match latest MLflow run for {table}")


if __name__=="__main__":
    serving()
    mlflow()
    grafana()
