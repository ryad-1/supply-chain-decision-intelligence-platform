import json
from superset.app import create_app
app = create_app()
from superset import db, security_manager
from superset.models.dashboard import Dashboard
from superset.models.slice import Slice
from superset.connectors.sqla.models import SqlaTable
from flask_login import login_user

client = app.test_client()
with app.test_request_context():
    admin = security_manager.find_role('Admin').user[0]
    login_user(admin)
    from flask import session
    with client.session_transaction() as s:
        s.update(session)
token = client.get('/api/v1/security/csrf_token/').get_json()['result']

for name in ('Executive Overview','Logistics Performance','Geographic Analysis',
             'Seller Scoring','Predictive Analytics','Recommendations','Business Decision Center','Machine Learning Performance'):
    with app.app_context():
        board = db.session.query(Dashboard).filter(Dashboard.dashboard_title.like('Supply Chain % '+name)).one()
        meta = json.loads(board.json_metadata)
        positions = json.loads(board.position_json)
        charts = {s.id:s.slice_name for s in board.slices}
        assert board.published and (meta['native_filter_configuration'] or name=='Machine Learning Performance')
        assert set(charts) == {v['meta']['chartId'] for v in positions.values()
                               if isinstance(v,dict) and v['type']=='CHART'}
    assert len(charts) == {'Executive Overview':15,'Logistics Performance':13,'Seller Scoring':13,
        'Geographic Analysis':9,'Predictive Analytics':10,'Recommendations':9,'Business Decision Center':23,
        'Machine Learning Performance':30}[name]
    for cid,title in charts.items():
        response = client.get(f'/api/v1/chart/{cid}/data/')
        assert response.status_code == 200, (cid,response.status_code)
        result = response.get_json()['result'][0]
        assert result['rowcount']>0, title
        if title=='Monthly Order Evolution':
            assert result['rowcount']>1 and sum(r['SUM(order_count)'] for r in result['data'])==99441
        if title=='SC | Orders by destination':
            assert sum(r['Orders by destination'] for r in result['data'])==99441
            context = json.loads(client.get(f'/api/v1/chart/{cid}').get_json()['result']['query_context'])
            context['queries'][0]['filters']=[dict(col='customer_state',op='IN',val=['SP'])]
            filtered = client.post('/api/v1/chart/data',json=context,headers={'X-CSRFToken':token})
            rows = filtered.get_json()['result'][0]['data']
            assert len(rows)==1 and rows[0]['customer_state']=='SP'
            print('SP',rows)
    print(name, len(charts), 'OK')
