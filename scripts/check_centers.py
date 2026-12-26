from verify import ROOT,get,sql
import json,base64,zipfile,io
from urllib.error import HTTPError

pwd=next(line.split("=",1)[1] for line in (ROOT/".env").read_text().splitlines() if line.startswith("SC_GRAFANA_ADMIN_PASSWORD="))
def api(p,data=None):
    return get("http://127.0.0.1:3011/api/"+p,data,{"Authorization":"Basic "+base64.b64encode(("admin:"+pwd).encode()).decode()})
assert api("datasources/uid/scpg/health")["status"]=="OK"
failed=[]
count=0
with zipfile.ZipFile(ROOT/"dashboards/before-ux-20261226.zip") as backup:
    for path in sorted((ROOT/"dashboards/grafana").glob("sc-*.json")):
        board=api("dashboards/uid/"+path.stem)["dashboard"]
        wanted=json.loads(path.read_text())
        assert [p["id"] for p in board["panels"]]==[p["id"] for p in wanted["panels"]]
        old="active/"+path.name
        if old in backup.namelist():
            orig=json.loads(backup.read(old))
            assert {p["id"] for p in orig["panels"]}<={p["id"] for p in board["panels"]}
        for p in board["panels"]:
            try:
                reply=api("ds/query",{"queries":p["targets"],"from":"now-14d","to":"now"})["results"]["A"]
                values=reply["frames"][0]["data"]["values"]
                assert values and values[0] and not reply.get("error"),reply.get("error")
                count+=1
            except Exception as ex:
                failed.append((path.stem,p["title"],ex.read().decode()[:300] if isinstance(ex,HTTPError) else str(ex)))
        print(board["title"],len(board["panels"]))
print("OK",count,"Failed",failed)
assert not failed
assert sql("select (select count(*) from monitoring.sc_events)=(select silver from monitoring.quality where dataset='orders_events')")=="t"
