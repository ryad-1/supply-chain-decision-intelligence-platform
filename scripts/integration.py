"""Run Spark integration scripts sequentially against an Olist replay."""
import argparse
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
args = argparse.ArgumentParser()
args.add_argument("--olist", type=int, required=True)
args.add_argument("--fixtures", type=int, default=12)
args.add_argument("--wait", action="store_true")
options = args.parse_args()
extra = {
    "bronze_streaming": ["--expected-total", str(options.olist+options.fixtures),
                         "--expected-olist", str(options.olist),
                         "--expected-test", str(options.fixtures)],
    "silver_streaming": ["--expected-bronze", str(options.olist+options.fixtures),
                         "--expected-silver", str(options.olist),
                         "--expected-quarantine", str(options.fixtures)]
}
logs = ROOT / "logs/integration"
logs.mkdir(parents=True, exist_ok=True)
failed = []
for path in sorted((ROOT / "tests/integration").glob("test_*.py")):
    name = path.stem[5:]
    while True:
        active = subprocess.check_output([
            "docker", "exec", "supply-chain-airflow", "python", "-c",
            """import sqlite3
db = sqlite3.connect('file:/opt/airflow/airflow.db?mode=ro', uri=True)
print(db.execute("select count(*) from dag_run where state in ('queued','running')").fetchone()[0])"""
        ], text=True).strip()
        if active == "0":
            break
        if not options.wait:
            raise SystemExit("Active DAG. Retry when idle or use --wait")
        time.sleep(20)
    with (logs / (name+".log")).open("w") as output:
        run = subprocess.run(["docker", "exec", "supply-chain-spark", "flock", "-w", "900",
                              "/tmp/supply-chain.lock", "spark-submit", "--properties-file",
                              "config/spark/spark-defaults.conf", "tests/integration/"+path.name,
                              *extra.get(name, [])], stdout=output, stderr=subprocess.STDOUT)
    print(name, run.returncode, flush=True)
    if run.returncode:
        failed.append(name)
if failed:
    raise SystemExit(str(failed))
