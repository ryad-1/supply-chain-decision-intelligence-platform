"""Run via stdin in the trusted Superset container. No passwords exported."""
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

def api(method, resource, body):
    response = client.open('/api/v1/' + resource, method=method, json=body,
                           headers={'X-CSRFToken': token})
    if not response.is_json or response.status_code >= 300:
        raise RuntimeError(resource, response.status_code, response.get_data(as_text=True)[:500])
    return response.get_json()


late = '100.0 * SUM(late_orders) / NULLIF(SUM(evaluable_deliveries),0)'
# Name, dataset, dimension, SQL measure, format, chart type
boards = {
    'Executive Overview': [
        ('Order status by state | delivered', 'regional_performance', 'customer_state', 'SUM(delivered_orders)', ',.0f', 'bar'),
        ('Product sales by state (BRL)', 'regional_performance', 'customer_state', 'SUM(total_product_value)', ',.0f', 'bar')],
    'Logistics Performance': [
        ('Delivery delays (%)', 'regional_performance', 'customer_state', late, '.2f', 'bar'),
        ('Delivery time by destination (days)', 'cube_logistics', 'customer_state', 'MAX(avg_delivery_days) FILTER (WHERE grouping_level = 6)', '.2f', 'bar'),
        ('Cancellations by month', 'daily_demand', 'date', 'SUM(canceled_orders)', ',.0f', 'line'),
        ('Route volume by origin', 'route_performance', 'seller_state', 'SUM(total_routes)', ',.0f', 'bar')],
    'Seller Scoring': [
        ('Seller portfolio', 'seller_scores', 'seller_category', 'COUNT(*)', ',.0f', 'pie'),
        ('Eligible sellers by state', 'seller_scores', 'seller_state', 'COUNT(*) FILTER (WHERE is_eligible)', ',.0f', 'bar'),
        ('Mean score of eligible sellers', 'seller_scores', 'seller_state', 'AVG(seller_score) FILTER (WHERE is_eligible)', '.2f', 'bar'),
        ('Late seller orders (%)', 'seller_scores', 'seller_state', late, '.2f', 'bar')],
    'Geographic Analysis': [
        ('Orders by destination', 'regional_performance', 'customer_state', 'SUM(total_orders)', ',.0f', 'bar'),
        ('Route distance (km)', 'route_performance', 'customer_state', 'SUM(avg_distance_km * known_distances) / NULLIF(SUM(known_distances),0)', ',.1f', 'bar'),
        ('Cities by order volume', 'regional_performance', 'customer_city', 'SUM(total_orders)', ',.0f', 'table'),
        ('Late routes (%)', 'route_performance', 'customer_state', '100.0 * SUM(late_routes) / NULLIF(SUM(evaluable_deliveries),0)', '.2f', 'bar')],
    'Predictive Analytics': [
        ('Predicted risk (%)', 'delay_predictions', 'customer_state', '100 * AVG(late_probability)', '.2f', 'bar'),
        ('Observed delays (%)', 'delay_predictions', 'customer_state', '100 * AVG(actual_is_late)', '.2f', 'bar'),
        ('Absolute error (days)', 'delivery_predictions', 'customer_state', 'AVG(absolute_error_days)', '.2f', 'bar'),
        ('Seven-day outlook', 'demand_forecasts', 'forecast_date', 'SUM(predicted_orders)', ',.0f', 'line')],
    'Recommendations': [
        ('Actions by priority', 'recommendations', 'priority', 'COUNT(*)', ',.0f', 'pie'),
        ('Actions by rule', 'recommendations', 'rule_id', 'COUNT(*)', ',.0f', 'bar'),
        ('Entities by type', 'recommendations', 'entity_type', 'COUNT(DISTINCT entity_id)', ',.0f', 'bar'),
        ('Action queue', 'recommendations', 'priority', 'COUNT(*)', ',.0f', 'table')]
}


def chart(board, dataset, spec):
    name, table, axis, sql, fmt, kind = spec
    title = 'SC | ' + name
    metric = dict(expressionType='SQL', sqlExpression=sql, label=name,
                  hasCustomLabel=True, optionName='metric_sc')
    viz = dict(bar='echarts_timeseries_bar', line='echarts_timeseries_line').get(kind, kind)
    dims = [axis]
    if kind == 'table':
        dims = (['priority', 'entity_type', 'entity_id', 'recommended_action']
                if table == 'recommendations' else ['customer_state', 'customer_city'])
    params = dict(viz_type=viz, datasource=f'{dataset}__table', metrics=[metric],
                  groupby=dims, row_limit=30, order_desc=True, adhoc_filters=[],
                  color_scheme='supersetColors', y_axis_format=fmt, show_legend=False,
                  rich_tooltip=True, dashboards=[board], emit_filter=True)
    if kind in ('line', 'bar'):
        params.update(x_axis=axis, groupby=[], show_value=kind == 'bar', x_axis_sort_asc=True)
    if kind == 'line':
        params.update(time_grain_sqla='P1M' if axis == 'date' else 'P1D',
                      granularity_sqla=axis, time_range='No filter', markerEnabled=True)
    if kind == 'pie':
        params.update(metric=metric, donut=True, show_labels=True, show_legend=True)
    query = dict(columns=dims, metrics=[metric], row_limit=30, orderby=[[metric, False]])
    if kind == 'line':
        query.update(columns=[], granularity=axis, is_timeseries=True,
                     extras={'time_grain_sqla': params['time_grain_sqla']}, orderby=[])
    context = dict(datasource=dict(id=dataset, type='table'), queries=[query],
                   form_data=params, result_format='json', result_type='full', force=True)
    result = api('POST', 'chart/data', context)['result'][0]
    if not result['data']:
        raise ValueError(title, 'no data')
    payload = dict(slice_name=title, viz_type=viz, params=json.dumps(params),
                   query_context=json.dumps(context), dashboards=[board])
    with app.app_context():
        existing = db.session.query(Slice).filter_by(slice_name=title).one_or_none()
        if existing:
            if {d.id for d in existing.dashboards} != {board}:
                raise ValueError('Shared or unmanaged chart', title)
            cid = existing.id
        else:
            cid = None
    if cid:
        api('PUT', f'chart/{cid}', dict(payload, datasource_id=dataset, datasource_type='table'))
    else:
        cid = api('POST', 'chart/', dict(payload, datasource_id=dataset, datasource_type='table'))['id']
    print(title, cid, result['rowcount'])
    return cid, title


def layout(rows):
    grid = 'GRID_ID'
    tree = {'DASHBOARD_VERSION_KEY': 'v2',
            'ROOT_ID': dict(id='ROOT_ID', type='ROOT', children=[grid]),
            grid: dict(id=grid, type='GRID', parents=['ROOT_ID'], children=[])}
    for i, row in enumerate(rows):
        key = f'ROW-sc{i}'
        tree[grid]['children'].append(key)
        tree[key] = dict(id=key, type='ROW', parents=['ROOT_ID', grid], children=[],
                         meta={'background': 'BACKGROUND_TRANSPARENT'})
        for cid, title in row:
            item = f'CHART-sc{cid}'
            tree[key]['children'].append(item)
            tree[item] = dict(id=item, type='CHART', children=[], parents=['ROOT_ID', grid, key],
                              meta=dict(chartId=cid, sliceName=title, width=12 // len(row),
                                        height=18 if len(row) == 3 else 52))
    return json.dumps(tree)


for name, specs in boards.items():
    with app.app_context():
        if db.session.query(Dashboard).filter_by(
                dashboard_title="Supply Chain — Business Decision Center").first():
            print("Extended dashboards detected. Use python scripts/visuals.py to refresh.")
            break
    title = 'Supply Chain - ' + name
    with app.app_context():
        current = db.session.query(Dashboard).filter_by(dashboard_title=title).one_or_none()
        board = current.id if current else None
        datasets = {t.table_name: t.id for t in db.session.query(SqlaTable)
                    if t.database.database_name == 'Supply Chain Lakehouse'}
        original = sorted((c.id, c.slice_name) for c in current.slices
                          if not c.slice_name.startswith('SC | ')) if current else []
        metadata = json.loads(current.json_metadata or '{}') if current else {}
    if not board:
        board = api('POST', 'dashboard/', dict(dashboard_title=title))['id']
    charts = [chart(board, datasets[s[1]], s) for s in specs]
    rows = []
    if original:
        rows = [original[:3], original[3:6], original[6:]]
        for cid, label in original:
            if label == 'Monthly Order Evolution':
                context = json.loads(client.get(f'/api/v1/chart/{cid}').get_json()['result']['query_context'])
                context['queries'][0]['is_timeseries'] = True
                result = api('POST', 'chart/data', context)['result'][0]
                if result['rowcount'] < 2:
                    raise ValueError('Monthly time axis missing')
                api('PUT', f'chart/{cid}', dict(query_context=json.dumps(context)))
    rows += [charts[i:i+2] for i in range(0, len(charts), 2)]
    metadata.update(cross_filters_enabled=True, color_scheme='supersetColors')
    column = {'Seller Scoring': 'seller_state', 'Recommendations': 'priority'}.get(name, 'customer_state')
    exclude = [c for c, label in original if label != 'Late Delivery Rate by State']
    exclude += [c for (c, _), spec in zip(charts, specs)
                if spec[1] in ('daily_demand', 'demand_forecasts')
                or (spec[1] == 'seller_scores' and column != 'seller_state')]
    fid = 'NATIVE_FILTER-sc' + str(board)
    filters = [f for f in metadata.get('native_filter_configuration', []) if f['id'] != fid]
    filters.append(dict(id=fid, type='NATIVE_FILTER', filterType='filter_select',
                        name=column.replace('_',' ').title(), cascadeParentIds=[],
                        targets=[dict(datasetId=datasets[specs[0][1]], column=dict(name=column))],
                        scope=dict(rootPath=['ROOT_ID'], excluded=exclude),
                        defaultDataMask=dict(extraFormData={}, filterState={}),
                        controlValues=dict(multiSelect=True, searchAllOptions=True)))
    metadata['native_filter_configuration'] = filters
    position = json.loads(layout([r for r in rows if r]))
    if name == 'Predictive Analytics':
        position['GRID_ID']['children'].insert(0, 'ROW-notice')
        position['ROW-notice'] = dict(id='ROW-notice', type='ROW', parents=['ROOT_ID','GRID_ID'],
                                      children=['MARKDOWN-notice'], meta={'background':'BACKGROUND_TRANSPARENT'})
        position['MARKDOWN-notice'] = dict(id='MARKDOWN-notice', type='MARKDOWN',
            parents=['ROOT_ID','GRID_ID','ROW-notice'], children=[],
            meta=dict(width=12,height=16,code='**Historical evaluation only.** Delay scores have low precision and are unsuitable for automated decisions. October demand is based on sparse observations.'))
    api('PUT', f'dashboard/{board}', dict(position_json=json.dumps(position),
                                           json_metadata=json.dumps(metadata), published=True))
    print(title, board)
