"""Deploy the dashboard specifications to the trusted local Superset app."""
from pathlib import Path
import subprocess
import sys

ROOT=Path(__file__).resolve().parents[1]
folder=ROOT/'dashboards'


def execute(code):
    auth=(folder/'superset.py').read_text(encoding='utf8').split("late = ")[0]
    subprocess.run(['docker','exec','-i','supply-chain-superset','python','-'],
                   input=(auth+'\n'+code).encode(),check=True)


if __name__=='__main__':
    if "--install" in sys.argv or "--data-only" in sys.argv:
        subprocess.run([sys.executable,"-B",str(ROOT/"airflow/dags/sc_snapshot.py"),"--orders"],check=True)
        subprocess.run(["docker","exec","-i","supply-chain-postgres","sh","-c",
                        'psql -Xq -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'],
                       input=(ROOT/"config/serving/visuals.sql").read_bytes(),check=True)
        from monitoring import generate
        generate()
        if "--data-only" in sys.argv:
            sys.exit(0)
    execute('\n'.join((folder/f).read_text(encoding='utf8') for f in ['decision.py','render.py']))
