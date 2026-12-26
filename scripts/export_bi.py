"""Export selected Superset dashboards and mask database connection details."""
import base64
import io
import subprocess
import zipfile
from pathlib import Path

root = Path(__file__).resolve().parents[1] / "dashboards"
auth = (root / "superset.py").read_text(encoding="utf8").split("def api(")[0]
code = auth + """
import base64, io, zipfile, yaml
with app.app_context():
    ids = [str(d.id) for d in db.session.query(Dashboard).filter_by(published=True)
           if d.dashboard_title.startswith('Supply Chain ') and not d.dashboard_title.endswith('[copy]')]
assert len(ids)==8
r=client.get('/api/v1/dashboard/export/?q=!('+','.join(ids)+')')
assert r.status_code==200
out=io.BytesIO()
with zipfile.ZipFile(io.BytesIO(r.data)) as z, zipfile.ZipFile(out,'w',zipfile.ZIP_DEFLATED) as dest:
    for path in z.namelist():
        data=z.read(path)
        if '/databases/' in path:
            fields=yaml.safe_load(data)
            fields={k:fields[k] for k in ('database_name','uuid','version') if k in fields}
            fields['sqlalchemy_uri']='postgresql+psycopg2://superset_reader:XXXXXXXXXX@postgres:5432/supply_chain'
            data=yaml.safe_dump(fields).encode()
        dest.writestr(path,data)
print('EXPORT='+base64.b64encode(out.getvalue()).decode())
"""
result = subprocess.check_output(["docker","exec","-i","supply-chain-superset","python","-"],
                                 input=code, text=True,encoding="utf8")
archive = base64.b64decode(result.split("EXPORT=")[-1].strip(),validate=True)
with zipfile.ZipFile(io.BytesIO(archive)) as z:
    assert z.testzip() is None
    assert sum("/charts/" in n for n in z.namelist())==122
    assert sum("/dashboards/" in n for n in z.namelist())==8
(root/"supply-chain.zip").write_bytes(archive)
print("Verified 122 charts, 8 dashboards")
