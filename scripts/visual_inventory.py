"""Document the live dashboard layout and compare it to the saved pre-UX export."""
from pathlib import Path
import io
import json
import subprocess
import zipfile
import yaml

ROOT=Path(__file__).resolve().parents[1]
folder=ROOT/"dashboards"
docs=ROOT/"docs/report"
shots=docs/"screens"
with zipfile.ZipFile(folder/"before-ux-20261226.zip") as saved:
    old=saved.read("superset-all.zip")

def read_bi(source):
    with zipfile.ZipFile(source) as z:
        assert z.testzip() is None
        charts={}
        boards={}
        for f in z.namelist():
            if '/charts/' in f:
                c=yaml.safe_load(z.read(f))
                charts[c['uuid']]=c['slice_name']
            if '/dashboards/' in f:
                b=yaml.safe_load(z.read(f))
                boards[b['uuid']]=b['dashboard_title']
        return charts,boards

initial,oldboards=read_bi(io.BytesIO(old))
actual,now=read_bi(folder/"supply-chain.zip")
assert initial.items()<=actual.items() and len(initial)==30 and len(actual)==122
assert all(now.get(k)==v for k,v in oldboards.items() if '[copy]' not in v)
query="""SELECT json_agg(json_build_object('id',d.id,'name',dashboard_title,'uuid',d.uuid,
'position',position_json::json,'published',published) ORDER BY d.id) FROM dashboards d"""
live=json.loads(subprocess.check_output(['docker','exec','-i','supply-chain-postgres','sh','-c',
       'psql -XAt -U "$POSTGRES_USER" -d superset_metadata'],input=query.encode()))
assert set(oldboards)<={b['uuid'] for b in live}
assert set(range(1,31)) <= {c['meta']['chartId'] for b in live for c in b['position'].values()
                             if isinstance(c,dict) and c.get('type')=='CHART'}
lines=['# Atlas des dashboards','',
       'Les liens ouvrent les instances locales. Les captures Edge montrent les sections successives, avec un léger recouvrement. Les identifiants de graphiques existants et leurs UUID Superset ont été contrôlés.','',
       '[Filtre SP](screens/filtered-SP.png) · [Carte du Brésil](screens/br-SP.png) · [Filtrage croisé HIGH](screens/priority.png)','']
def write(title,url,uid,items):
    images=sorted(shots.glob(str(uid)+'-*.png'),key=lambda f:int(f.stem.split('-')[-1]))
    assert images,title
    lines.extend([f'## [{title}]({url}) · {len(items)}','',
        ' · '.join(f'[Vue {i}](screens/{f.name})' for i,f in enumerate(images,1)),'',
        'Identifiant | Élément | Origine','---|---|---'])
    for key,name,base in items:
        name=name.replace('|','·')
        lines.append(f"{key} | {name} | {'Conservé' if base else 'Ajouté'}")
    lines.append('')

for b in live:
    if not b['published']:continue
    i=b['id']
    items=[]
    for v in b['position'].values():
        if isinstance(v,dict) and v.get('type')=='CHART':
            m=v['meta']
            items.append((m['chartId'],m.get('sliceNameOverride') or m['sliceName'],m['chartId']<=30))
    write(b['name'],f'http://localhost:8088/superset/dashboard/{i}/',i,sorted(items))
for path in sorted((folder/'grafana').glob('sc-*.json')):
    d=json.loads(path.read_text())
    uid=d['uid']
    limit={'sc-health':5,'sc-stream':7}.get(uid,0)
    write(d['title'],f'http://localhost:3011/d/{uid}/supply-chain',uid,
          [(p['id'],p['title'],p['id']<=limit) for p in d['panels']])
(docs/'atlas.md').write_text('\n'.join(lines),encoding='utf8')
with zipfile.ZipFile(docs/'captures.zip','w',zipfile.ZIP_DEFLATED) as z:
    for p in shots.glob('*.png'):z.write(p,'screens/'+p.name)
    z.write(docs/'atlas.md','atlas.md')
with zipfile.ZipFile(folder/'grafana-provisioning.zip','w',zipfile.ZIP_DEFLATED) as z:
    for directory in (folder/'grafana',ROOT/'config/grafana'):
        for p in directory.rglob('*'):
            if p.is_file():z.write(p,p.relative_to(ROOT))
print(len(actual),'charts, 30 original UUIDs, 7 original dashboards,',len(list(shots.glob('*.png'))),'screens')
