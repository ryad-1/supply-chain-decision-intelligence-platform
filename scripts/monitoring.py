"""Provision local monitoring without printing or replacing existing passwords."""
import json
import secrets
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DS = {"type": "postgres", "uid": "scpg"}
STREAM = "monitoring.stream_metrics"
QUALITY = "monitoring.quality"
AGE = f"SELECT extract(epoch FROM now()-max(_published_at))/60 AS minutes FROM {STREAM}"
FAIL = f"SELECT count(*) AS failures FROM {QUALITY} WHERE NOT passed"
SPIKE = f"""SELECT count(*) AS spikes FROM {STREAM}
WHERE is_anomaly AND window_start=(SELECT max(window_start) FROM {STREAM})"""


def panels(specs):
    result = []
    for i, (title, kind, sql, x, y, w, h, unit) in enumerate(specs, 1):
        target = dict(refId="A", datasource=DS, rawSql=sql, rawQuery=True,
                      format="time_series" if kind == "timeseries" else "table")
        defaults = dict(unit=unit)
        if kind == "stat":
            defaults.update(decimals=0,color=dict(mode="fixed",fixedColor="blue"))
            if sql in (AGE, FAIL):
                defaults.update(color=dict(mode="thresholds"),thresholds=dict(
                    mode="absolute",steps=[dict(value=None,color="green"),
                                           dict(value=45 if sql==AGE else 1,color="red")]))
            elif "is_anomaly" in sql or "sum(rejected)" in sql:
                defaults["color"]["fixedColor"]="orange"
        result.append(dict(id=i, title=title, type=kind, datasource=DS, targets=[target],
                           gridPos=dict(x=x, y=y, w=w, h=h),
                           fieldConfig=dict(defaults=defaults),
                           options=dict(colorMode="value", graphMode="none",
                                        reduceOptions=dict(calcs=["lastNotNull"]))))
    return result


def generate():
    folder = ROOT / "dashboards/grafana"
    folder.mkdir(parents=True, exist_ok=True)
    q = f"FROM {QUALITY} WHERE dataset='orders_events'"
    for uid, title, specs in [
        ("sc-stream", "Flux et anomalies", [
            ("Messages Kafka lus", "stat", "SELECT bronze "+q, 0,0,6,4,"short"),
            ("Événements uniques", "stat", "SELECT silver "+q, 6,0,6,4,"short"),
            ("Commandes créées", "stat", f"SELECT sum(event_count) FROM {STREAM}", 12,0,6,4,"short"),
            ("Pics détectés", "stat", f"SELECT count(*) FROM {STREAM} WHERE is_anomaly", 18,0,6,4,"short"),
            ("Créations par heure active · horloge de rejeu", "timeseries",
             f"""SELECT window_start - max(window_start) OVER () + now() AS time,
             event_count AS "Commandes", baseline_mean AS "Moyenne mobile" FROM {STREAM} ORDER BY 1""",0,4,24,9,"short"),
            ("Anomalies · dates Olist (UTC)", "table",
             f"""SELECT window_start,event_count,round(z_score::numeric,2) AS z,anomaly_type
             FROM {STREAM} WHERE is_anomaly ORDER BY 1 DESC LIMIT 100""",0,13,12,8,"none"),
            ("Réception Kafka · événements validés par minute", "table",
             """SELECT received_at,event_type,events,last_event_time
             FROM monitoring.event_flow ORDER BY 1 DESC,2 LIMIT 100""",12,13,12,8,"none")]),
        ("sc-health", "Qualité et publication", [
            ("Âge de publication", "stat", AGE,0,0,6,4,"m"),
            ("Tables en échec GX", "stat", FAIL,6,0,6,4,"short"),
            ("En quarantaine", "stat", f"SELECT sum(rejected) FROM {QUALITY}",12,0,6,4,"short"),
            ("Connexions PostgreSQL", "stat", "SELECT numbackends FROM pg_stat_database WHERE datname=current_database()",18,0,6,4,"short"),
            ("Bilan Bronze → Silver · dernier succès publié", "table",
             f"SELECT * FROM {QUALITY} ORDER BY rejected DESC,dataset",0,4,24,12,"none")])
    ]:
        dashboard = dict(uid=uid,title=title,schemaVersion=39,timezone="utc",
                         time={"from":"now-7d","to":"now"},refresh="1m",panels=panels(specs))
        (folder / (uid+".json")).write_text(json.dumps(dashboard, indent=2)+"\n")
    if __package__:
        from .centers import generate as extend
    else:
        from centers import generate as extend
    extend()
    rules = []
    for uid, name, sql, limit in [
        ("sc-telemetry", "Trois collectes techniques manquantes",
         "SELECT extract(epoch FROM now()-max(sampled))/60 AS minutes FROM monitoring.sc_resources",30),
        ("sc-training", "Dernier entraînement MLflow en échec",
         """SELECT count(*) AS failed FROM (SELECT DISTINCT ON(model) model,status
         FROM monitoring.sc_runs ORDER BY model,trained DESC) latest WHERE status='FAILED'""",0),
        ("sc-age", "Publication de plus de 45 minutes", AGE, 45),
        ("sc-quality", "Échec Great Expectations publié", FAIL, 0),
        ("sc-spike", "Pic sur la dernière heure active", SPIKE, 0)
    ]:
        source = dict(refId="A", datasourceUid="scpg", relativeTimeRange={"from":600,"to":0},
                      model=dict(refId="A", datasource=DS, rawSql=sql, rawQuery=True, format="table"))
        test = dict(refId="B", datasourceUid="__expr__", relativeTimeRange={"from":0,"to":0},
                    model=dict(refId="B", type="threshold", expression="A",
                               datasource=dict(type="__expr__",uid="__expr__"),
                               conditions=[dict(type="query", evaluator=dict(type="gt",params=[limit]),
                                                operator=dict(type="and"),query=dict(params=["B"]),
                                                reducer=dict(type="last",params=[]))]))
        rules.append(dict(uid=uid,title=name,condition="B",data=[source,test],
                          noDataState="Alerting",execErrState="Error",**{"for":"2m"}))
    group = dict(orgId=1,name="Supply Chain",folder="Supply Chain",interval="1m",rules=rules)
    path = ROOT / "config/grafana/alerting"
    path.mkdir(parents=True,exist_ok=True)
    (path/"rules.yaml").write_text(json.dumps(dict(apiVersion=1,groups=[group]),indent=2)+"\n")


def setup():
    env = ROOT / ".env"
    values = dict(line.split("=",1) for line in env.read_text(encoding="utf-8-sig").splitlines()
                  if "=" in line and not line.startswith("#"))
    for key in ("SC_GRAFANA_ADMIN_PASSWORD","SC_GRAFANA_READER_PASSWORD"):
        if not values.get(key):
            values[key] = secrets.token_hex(24)
            with env.open("a", encoding="utf-8") as file:
                file.write(f"\n{key}={values[key]}\n")
    password = values["SC_GRAFANA_READER_PASSWORD"]
    if not password.isalnum() or len(password) < 24:
        raise ValueError("Expected an alphanumeric monitoring secret of at least 24 characters")
    sql = f"""
    BEGIN;
    SELECT NOT EXISTS (SELECT FROM pg_roles WHERE rolname='sc_monitor') AS missing
    \\gset
    \\if :missing
    CREATE ROLE sc_monitor LOGIN PASSWORD '{password}';
    \\endif
    GRANT USAGE ON SCHEMA monitoring TO sc_monitor;
    GRANT SELECT ON ALL TABLES IN SCHEMA monitoring TO sc_monitor;
    ALTER DEFAULT PRIVILEGES IN SCHEMA monitoring GRANT SELECT ON TABLES TO sc_monitor;
    COMMIT;
    """
    subprocess.run(["docker","exec","-i","supply-chain-postgres","sh","-c",
                    'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'],
                   input=sql,text=True,check=True,stderr=subprocess.DEVNULL)


if __name__ == "__main__":
    generate()
    setup()
