CSS="""
.dashboard {background:#eef3f9;color:#102942;font-family:Inter,Segoe UI,sans-serif}
.dashboard-content {padding:12px 16px 28px}
.dashboard-component-chart-holder {border:1px solid #dae4ef!important;border-radius:14px!important;
box-shadow:0 3px 9px #102a4710;overflow:hidden;padding:12px!important;background:white}
.dashboard-component-chart-holder:has(.big_number_total) {border-top:3px solid #079ab8!important}
.dashboard-component-chart-holder .header-title {color:#153859;font-weight:650;font-size:15px}
.dashboard-markdown h3 {color:#183855;font-weight:650;font-size:17px;margin:5px 0}
.dashboard-markdown a {color:#056883;font-weight:600}
.dashboard-markdown a:hover {color:#038eae;text-decoration:underline}
.dashboard-component-chart-holder .big_number_total .header-line {font-weight:650!important;color:#103457!important}
.dashboard-component-chart-holder:has(.dashboard-markdown) {background:transparent!important;border:0!important;box-shadow:none!important;padding:0!important}
.dashboard-markdown h3 {border-left:4px solid #03a5c0;padding-left:12px}
.dashboard-markdown p {margin-bottom:4px}
.dashboard-markdown {overflow:auto!important}
.dashboard-markdown:has(h3) {overflow:hidden!important;padding-block:5px!important}
.dashboard-markdown:has(h3) h3 {margin:0!important}
.dashboard-component-chart-holder table th {background:#edf5fb!important;color:#143957}
.dashboard-component-chart-holder table td {font-size:12px}
@media(max-width:800px){.dashboard-content{padding:2px}.dashboard-component-chart-holder{padding:6px!important}}
"""
def create(bid, block, index):
    label,t,kind,axis,expressions,fmt,limit=block
    name=f'{titles[index]} · {label}'
    dataset=datasets[t]
    viz={'kpi':'big_number_total','bar':'echarts_timeseries_bar','line':'echarts_timeseries_line'}.get(kind,kind)
    dims=axis.split()
    metrics=[dict(expressionType='SQL',label=n,sqlExpression=v,hasCustomLabel=True,
                  optionName=f'metric_sc{j}') for j,(n,v) in enumerate(expressions.items())]
    metric=metrics[0]
    if list(expressions.values())==['count(*)']:fmt=',.0f'
    params=dict(viz_type=viz,datasource=f'{dataset}__table',metrics=metrics,metric=metric,
        groupby=dims,adhoc_filters=[],row_limit=limit,order_desc=True,show_legend=len(metrics)>1,
        color_scheme='supersetColors',rich_tooltip=True,dashboards=[bid],emit_filter=True,
        y_axis_format=fmt,number_format=fmt,time_range='No filter',show_empty_columns=True)
    q=dict(columns=dims,metrics=metrics,row_limit=limit,orderby=[[metric,False]])
    if kind in ('bar','line'):
        params.update(x_axis=axis,groupby=[],x_axis_sort_asc=True,truncateXAxis=True,
                      x_axis_sort_series='name',x_axis_sort_series_ascending=True,
                      show_value=False,legendOrientation='top',x_axis_label_rotation=35,
                      markerEnabled=kind=='line' and limit<100,markerSize=5,lineStyle='solid')
        if kind=='line':
            q['orderby']=[[axis,True]]
            if axis in ('month_start','day'):
                params.update(granularity_sqla=axis,time_grain_sqla='P1M' if axis=='month_start' else 'P1D',
                              x_axis_time_format='%b %y' if axis=='month_start' else '%d %b')
                q.update(columns=[],granularity=axis,is_timeseries=True,orderby=[],
                         extras={'time_grain_sqla':params['time_grain_sqla']})
    if kind=='kpi':
        params.update(subheader='',header_font_size=0.45,subheader_font_size=0.15)
        q['orderby']=[]
    if kind=='table':
        sort={'sc_top':'seller_score','sc_risk':'late_rate_pct','sc_sellers':'total_orders',
              'sc_horizon':'horizon_day','sc_metrics':'trained','detected_anomalies':'window_start'}.get(t,'priority')
        ascending=sort in ('horizon_day','priority')
        if sort not in dims:sort=dims[0]
        q.pop('metrics')
        q.update(orderby=[[sort,ascending]])
        params.update(query_mode='raw',all_columns=dims,groupby=[],metrics=[],include_search=True,page_length=10,allow_render_html=False,
                      order_by_cols=[json.dumps([sort,ascending])],show_cell_bars=False,
                      column_config={x:{'d3NumberFormat':',.2f'} for x in dims if x in
                      ('seller_score','late_rate_pct','avg_review_score','metric_value','baseline_mean','z_score')})
    if kind=='pie':params.update(donut=True,show_labels=True,show_legend=True,legendOrientation='right',label_type='percent')
    if kind=='country_map':params.update(entity=axis,select_country='brazil',linear_color_scheme='schemeBlues',color_scheme='',number_format=',.0f')
    if kind=='heatmap':
        params.update(all_columns_x=dims[0],all_columns_y=dims[1],x_axis=dims[0],y_axis=dims[1],
                      linear_color_scheme='schemeBlues',show_values=limit<100,show_legend=True,
                      normalize_across='heatmap',canvas_rendering=True,left_margin='auto',bottom_margin='auto')
    ctx=dict(datasource=dict(id=dataset,type='table'),queries=[q],form_data=params,
             result_format='json',result_type='full',force=True)
    print(name,flush=True)
    result=api('POST','chart/data',ctx)['result'][0]
    assert result['rowcount'] and (kind=='table' or any(r.get(metric['label']) is not None for r in result['data'])),name
    cid=existing.get(name)
    payload=dict(slice_name=name,viz_type=viz,params=json.dumps(params),query_context=json.dumps(ctx),
                 datasource_id=dataset,datasource_type='table',dashboards=[bid])
    if cid:
        payload['dashboards']=list({bid}|{d for d,cs in before.items() if any(c[0]==cid for c in cs)})
        api('PUT',f'chart/{cid}',payload)
    else:
        cid=api('POST','chart/',payload)['id']
    return cid,label,t,kind

filters=[('customer_state','Destination',{'sc_activity','sc_categories','sc_regions','sc_routes','sc_test','regional_performance','route_performance','cube_logistics','delay_predictions','delivery_predictions'}),
 ('month_start','Mois d’achat',{'sc_activity','sc_categories'}),
 ('category','Catégorie produit',{'sc_categories'}),
 ('seller_category','Profil vendeur',{'sc_sellers','sc_top','sc_risk','seller_scores'}),
 ('seller_state','État vendeur',{'sc_sellers','sc_top','sc_risk','seller_scores','route_performance','sc_routes'}),
 ('priority','Priorité',{'recommendations','sc_priority'}),
 ('rule_id','Règle',{'recommendations','sc_priority'}),
 ('status','Statut',{'recommendations','sc_priority'})]
for index,groups in enumerate(sections):
    bid=ids[index]
    board=client.get('/api/v1/dashboard/'+str(bid)).get_json()['result']
    meta=json.loads(board['json_metadata'] or '{}')
    originals=[c for c in before.get(bid,[]) if not c[1].startswith(titles[index]+' · ')]
    grid='GRID_ID'
    tree={'DASHBOARD_VERSION_KEY':'v2','ROOT_ID':dict(id='ROOT_ID',type='ROOT',children=[grid]),
          grid:dict(id=grid,type='GRID',parents=['ROOT_ID'],children=[])}
    used={}
    def row(content):
        key='ROW-'+str(len(tree[grid]['children']))
        tree[grid]['children'].append(key)
        tree[key]=dict(id=key,type='ROW',parents=['ROOT_ID',grid],children=[],meta=dict(background='BACKGROUND_TRANSPARENT'))
        if isinstance(content,str):
            child='MARKDOWN-'+key
            tree[key]['children'].append(child)
            tree[child]=dict(id=child,type='MARKDOWN',parents=['ROOT_ID',grid,key],children=[],
                             meta=dict(width=12,height=7 if content.startswith('###') else 11,code=content))
            return
        for spec in content:
            if isinstance(spec,int):
                cid,label,t=originals[spec-1]
                kind=legacy[cid]['viz_type']
                label=label.replace('SC | ','').replace('KPI - ','')
                if kind=='echarts_timeseries_bar':
                    params=dict(legacy[cid],show_value=False,rich_tooltip=True,x_axis_label_rotation=35)
                    api('PUT',f'chart/{cid}',dict(params=json.dumps(params)))
            else:
                cid,label,t,kind=create(bid,spec,index)
            used[cid]=t
            child=f'CHART-sc{cid}'
            tree[key]['children'].append(child)
            h=20 if kind in ('kpi','big_number_total') else 60 if kind in ('country_map','heatmap') else 50
            tree[child]=dict(id=child,type='CHART',children=[],parents=['ROOT_ID',grid,key],
                             meta=dict(chartId=cid,sliceName=label,sliceNameOverride=label,width=12//len(content),height=h))
    nav='   ·   '.join(f'[{n}](/superset/dashboard/{ids[j]}/)' for j,n in enumerate(
        ['Synthèse','Logistique','Vendeurs','Brésil','Prévisions','Actions','Décisions','Modèles']))
    row(nav+'\n\n**Olist   /   Brésil   ·   2016–2018**   |   Données historiques • Les filtres ciblent les graphiques compatibles.')
    for heading,rows in groups:
        row('### '+heading)
        for items in rows:row(items)
    assert set(c[0] for c in before.get(bid,[]))<=set(used), 'Unmanaged chart, review layout'
    flist=meta.get('native_filter_configuration',[])
    for col,label,targets in filters:
        scope=[cid for cid,t in used.items() if t in targets]
        if not scope or index==7:continue
        matching=next((f for f in flist if f.get('targets') and f['targets'][0].get('column',{}).get('name')==col),None)
        if not matching:
            matching=dict(id=f'NATIVE_FILTER-{bid}-{col}',type='NATIVE_FILTER',filterType='filter_select',name=label,
                          cascadeParentIds=[],targets=[dict(datasetId=datasets[used[scope[0]]],column=dict(name=col))],
                          defaultDataMask=dict(extraFormData={},filterState={}),controlValues=dict(multiSelect=True,searchAllOptions=True))
            flist.append(matching)
        if col in ('seller_category','seller_state'):
            matching['targets'][0]['datasetId']=datasets['sc_sellers']
        if col=='priority':
            matching['targets'][0]['datasetId']=datasets['recommendations']
        matching['scope']=dict(rootPath=['ROOT_ID'],excluded=[c for c in used if c not in scope])
    cross=meta.get('chart_configuration',{})
    for c,t in used.items():
        adjacent=[n for n,k in used.items() if k==t and n!=c]
        if adjacent and str(c) not in cross:
            cross[str(c)]=dict(id=c,crossFilters=dict(scope=dict(rootPath=['ROOT_ID'],excluded=[n for n in used if n not in adjacent]),chartsInScope=adjacent))
    meta.update(native_filter_configuration=flist,cross_filters_enabled=True,chart_configuration=cross,
                global_chart_configuration=dict(scope=dict(rootPath=['ROOT_ID'],excluded=[]),chartsInScope=list(used)),
                label_colors={**meta.get('label_colors',{}),'HIGH':'#D84B50','MEDIUM':'#E99428','EXCELLENT':'#099879',
                              'AT_RISK':'#D84B50','GOOD':'#089AC2','INSUFFICIENT_DATA':'#91A4B7','AVERAGE':'#EC9838',
                              'delivered':'#0C947E','canceled':'#D84B50','Retards':'#D24A51','Observé':'#173959','Prévu':'#00A7C2'})
    # A categorical dashboard palette overrides the native choropleth scale.
    if index==3:
        meta['color_scheme']=''
    api('PUT',f'dashboard/{bid}',dict(css=CSS,json_metadata=json.dumps(meta),position_json=json.dumps(tree),published=True))
    print('DONE',titles[index],len(used),flush=True)
