"""Download portable NiFi process groups over the container loopback interface."""
import json
import subprocess
from pathlib import Path

dest = Path(__file__).resolve().parents[1] / "config/nifi"
dest.mkdir(parents=True, exist_ok=True)


def api(path):
    # The development image uses a self-signed certificate. Keep calls in NiFi.
    command = """
    set -eu
    url=https://localhost:8443/nifi-api
    token=$(printf %s "$SINGLE_USER_CREDENTIALS_PASSWORD" |
        curl -kfSs --data-urlencode "username=$SINGLE_USER_CREDENTIALS_USERNAME" \
        --data-urlencode 'password@-' "$url/access/token")
    printf 'Authorization: Bearer %s\\n' "$token" | curl -kfSs -H @- "$url/$1"
    """
    return json.loads(subprocess.check_output(["docker","exec","supply-chain-nifi",
                                               "sh","-c",command,"sh",path]))


root = api("flow/process-groups/root")["processGroupFlow"]["flow"]
expected = {"PG_BATCH_INGESTION","PG_STREAM_INGESTION"}
for group in root["processGroups"]:
    name = group["component"]["name"]
    if name not in expected:
        continue
    snapshot = api("process-groups/"+group["id"]+"/download")
    assert snapshot["flowContents"]["name"] == name
    assert not snapshot.get("parameterContexts")
    for service in snapshot["flowContents"].get("controllerServices", []):
        if any(v and any(x in k.lower() for x in ("password","secret","token"))
               for k,v in service.get("properties",{}).items()):
            raise ValueError("Review sensitive controller service fields")
    (dest/(name+".json")).write_text(json.dumps(snapshot,indent=2)+"\n",encoding="utf8")
    print(name,len(snapshot["flowContents"]["processors"]))
    expected.remove(name)
assert not expected
