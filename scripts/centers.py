"""Extend the original Grafana specifications while retaining existing panel ids."""
import json
from pathlib import Path

root=Path(__file__).resolve().parents[1]
folder=root/"dashboards/grafana"
ds=dict(type="postgres",uid="scpg")
names={"sc-stream":"Flux et anomalies","sc-health":"Qualité et publication",
       "sc-anomaly":"Anomaly Detection Monitoring","sc-pipeline":"Pipeline Monitoring",
       "sc-mlops":"Supply Chain — MLOps Monitoring Center",
       "sc-live":"Supply Chain — Business Operations Live","sc-infra":"Infrastructure Monitoring"}
blue="#37C6EF"
green="#35CE9A"
orange="#FFA454"
red="#FF626F"


def generate():
    all_boards={}
    for uid,name in names.items():
        panels=[]
        if uid in ('sc-stream','sc-health'):
            panels=json.loads((folder/(uid+'.json')).read_text())['panels']
            for p in panels:
                p['description']='Instantané publié · '+p['title']
                if p['type']=='stat':
                    d=p['fieldConfig']['defaults']
                    if d['color']['mode']=='fixed':
                        d['color']['fixedColor']=orange if d['color']['fixedColor']=='orange' else blue
                    p['options']['colorMode']='value'
        y=max([p['gridPos']['y']+p['gridPos']['h'] for p in panels]+[0])
        def row(*specs,h=8):
            nonlocal y
            for i,s in enumerate(specs):
                title,kind,sql,unit,color,description=s
                target=dict(refId='A',datasource=ds,rawSql=sql,rawQuery=True,
                            format='time_series' if kind=='timeseries' else 'table')
                default=dict(unit=unit,color=dict(mode='palette-classic'),noValue='—')
                options=dict(legend=dict(showLegend=True,displayMode='list',placement='bottom'),
                             tooltip=dict(mode='multi',sort='desc'))
                if kind in ('stat','gauge'):
                    default.update(color=dict(mode='fixed',fixedColor=color),decimals=2 if unit in ('percent','s','d','short2') else 0)
                    if unit=='short2':default['unit']='none'
                    if kind=='gauge':
                        default.update(min=0,max=100,color=dict(mode='thresholds'),
                            thresholds=dict(mode='absolute',steps=[dict(color=green,value=None),
                            dict(color=orange,value=80),dict(color=red,value=95)]))
                    options.update(reduceOptions=dict(calcs=['lastNotNull'],fields='/.*/',values=False),
                                   colorMode='value',graphMode='none',textMode='value')
                elif kind=='timeseries':
                    default['custom']=dict(drawStyle='line',fillOpacity=14,lineWidth=2,showPoints='always',pointSize=5)
                elif kind=='table':
                    options.update(showHeader=True,cellHeight='sm')
                elif kind=='barchart':
                    options.update(showValue='auto',orientation='auto',groupWidth=0.75,barWidth=0.88)
                w=24//len(specs)
                panels.append(dict(id=max([p['id'] for p in panels]+[0])+1,title=title,type=kind,
                    description=description or title,datasource=ds,targets=[target],
                    gridPos=dict(x=i*w,y=y,w=w,h=h),options=options,fieldConfig=dict(defaults=default,overrides=[])))
            y+=h
        def stat(label,expr,unit='none',color=blue,kind='stat'):
            if unit=='dateTimeAsIso':
                expr=f"extract(epoch FROM (SELECT {expr}))*1000 AS utc"
            return (label,kind,'SELECT '+expr,unit,color,label+' · dernière collecte disponible, UTC')
        def panel(title,sql,kind='table',unit='none',help=''):
            return title,kind,sql,unit,blue,help
        def line(title,sql,unit='none'):
            return panel(title,sql,'timeseries',unit,'Heure UTC · la plage du dashboard détermine la fenêtre visible.')
        q=" FROM monitoring.quality WHERE dataset='orders_events'"
        ev=" FROM monitoring.sc_events"
        stream=" FROM monitoring.stream_metrics"
        dag=" FROM monitoring.sc_dags"
        quality=" FROM monitoring.quality"
        gx=" FROM monitoring.sc_gx"
        runs=" FROM monitoring.sc_runs"
        infra=" FROM monitoring.sc_resources"
        age="extract(epoch from now()-max(_published_at))/60"+stream
        last=stat('Dernière réception Kafka · UTC','max(received)'+ev,'dateTimeAsIso')
        pub=stat('Dernière publication · UTC','max(_published_at)'+stream,'dateTimeAsIso')
        throughput=line('Débit validé · événements/min par type',"SELECT received_at AS time,event_type AS metric,events"+' FROM monitoring.event_flow ORDER BY 1')
        events=panel('Derniers événements · réception / métier',"SELECT received,event_type,business_time,part AS partition,position AS offset_kafka,round(latency::numeric,1) AS delai_s"+ev+" ORDER BY received DESC LIMIT 40")
        alerts=panel('Pics sur créations · heure métier Olist',"SELECT window_start,event_count,round(baseline_mean::numeric,2) reference,round(z_score::numeric,2) z_score"+stream+" WHERE is_anomaly ORDER BY 1 DESC")
        if uid=='sc-stream':
            row(stat('Traitements · valides et rejets','silver+rejected'+q),
                stat('Rejets','rejected'+q,'none',orange),stat('Dernier lot · latence moyenne Kafka → Silver','avg(latency)'+ev+' WHERE part_processed=(SELECT max(part_processed)'+ev+')','s'),
                stat('Pic de débit · événements/min','max(n) FROM (SELECT sum(events) n FROM monitoring.event_flow GROUP BY received_at) t'),h=4)
            row(last,pub,h=4)
            row(throughput,line('Offsets validés · prochain offset par partition',"SELECT checked AS time,'P'||part AS metric,position FROM monitoring.sc_offsets ORDER BY 1"))
            row(panel('Répartition des événements validés','SELECT event_type,sum(events) volume FROM monitoring.event_flow GROUP BY 1','barchart'),events)
        if uid=='sc-health':
            row(stat('Lignes Bronze','sum(bronze)'+quality),stat('Valides Silver','sum(silver)'+quality,'none',green),
                stat('Doublons isolés','sum(duplicates)'+quality,'none',orange),
                stat('Conformité hors doublons','100.0*sum(silver)/nullif(sum(bronze-duplicates),0)'+quality,'percent',green),h=4)
            row(stat('Dernier rapport GX réussi','max(t) FROM (SELECT checked t'+gx+' GROUP BY checked,dataset HAVING bool_and(passed)) ok','dateTimeAsIso'),
                stat('Attentes GX évaluées','count(*)'+gx),stat('Attentes en échec','count(*) filter(where not passed)'+gx,'none',orange),h=4)
            row(line('Contrôles GX · rapports finaux',"SELECT checked AS time,count(*) AS total,count(*) filter(where not passed) AS echecs"+gx+' GROUP BY 1 ORDER BY 1'),
                panel('Bilan des règles · rapports finaux',"SELECT replace(rule,'expect_','') regle,count(*) tests,count(*) filter(where not passed) echecs,sum(errors) erreurs"+gx+' GROUP BY 1 ORDER BY 3 DESC,2 DESC'))
        if uid=='sc-anomaly':
            row(*[stat(label,expr+stream,unit,c) for label,expr,unit,c in [
                ('Pics','count(*) filter(where is_anomaly)','none',orange),('Heures actives','count(*)','none',blue),
                ('Volume maximal / h','max(event_count)','none',blue),('Z-score maximal','max(z_score)','short2',orange)]],h=4)
            clock='window_start-max(window_start) over()+now()'
            row(line('Volumes Olist · temps relatif à la dernière heure active',f'SELECT {clock} AS time,event_count AS volume,baseline_mean AS reference,case when is_anomaly then event_count end AS pics'+stream+' ORDER BY 1'))
            row(line('Écart normalisé · temps relatif',f'SELECT {clock} AS time,z_score,3 AS seuil'+stream+' ORDER BY 1'),alerts)
            row(panel('Diagnostic · 20 fenêtres actives précédentes, minimum 5 créations et z ≥ 3','SELECT window_start,window_end,event_count,baseline_count,baseline_mean,baseline_stddev,z_score,is_anomaly,anomaly_type'+stream+' ORDER BY 1 DESC'))
        if uid=='sc-pipeline':
            row(stat('Exécutions réussies',"count(*) filter(where state='success')"+dag,'none',green),
                stat('Échecs',"count(*) filter(where state='failed')"+dag,'none',red),
                stat('Dernier succès',"max(end_date) filter(where state='success')"+dag,'dateTimeAsIso'),
                stat('Âge du flux publié',age,'m'),h=4)
            row(panel('État Airflow au dernier relevé','SELECT DISTINCT ON(dag_id) dag_id,state,start_date,end_date,round(seconds) duree_s'+dag+' ORDER BY dag_id,start_date DESC'),
                panel('Publications · lignes et fraîcheur','SELECT source,volume,generated,published,round(extract(epoch FROM now()-published)/60) minutes FROM monitoring.sc_publications ORDER BY published DESC'))
            row(line('Durée des DAG terminés · secondes','SELECT start_date AS time,dag_id AS metric,seconds'+dag+' WHERE end_date IS NOT NULL ORDER BY 1','s'),
                panel('Journal des exécutions','SELECT dag_id,state,start_date,end_date,round(seconds) duree_s'+dag+' ORDER BY 3 DESC'))
        if uid=='sc-live':
            row(*[stat(label,f"count(*) filter(where event_type='ORDER_{status}')"+ev,'none',c)
                   for label,status,c in [('Créées','CREATED',blue),('Approuvées','APPROVED',green),('Expédiées','SHIPPED',blue),('Livrées','DELIVERED',green)]],h=4)
            row(pub,stat('Fraîcheur · cycle de 15 min',age,'m'),stat('Dernier cycle rapide',"CASE state WHEN 'success' THEN 1 WHEN 'running' THEN 2 ELSE 0 END AS etat"+dag+" WHERE dag_id='supply_chain_speed' ORDER BY start_date DESC LIMIT 1"),
                stat('Collecte technique · 10 min','max(sampled) FROM monitoring.sc_resources','dateTimeAsIso'),h=4)
            row(throughput,events)
            row(alerts,panel('Actions du flux · revue humaine','SELECT priority,rule_id,metric_name,metric_value,recommended_action FROM monitoring.sc_ops'))
        if uid=='sc-mlops':
            row(stat('Modèles enregistrés','count(distinct model) filter(where version is not null)'+runs),
                stat('Dernier entraînement','max(trained)'+runs,'dateTimeAsIso'),
                stat('Versions au registre','count(version)'+runs),
                stat('Échecs MLflow',"count(*) filter(where status='FAILED')"+runs,'none',orange),h=4)
            row(panel('Dernières versions enregistrées','SELECT DISTINCT ON(model) model,version,status,trained,round(seconds,1) duree_s,method'+runs+' WHERE version IS NOT NULL ORDER BY model,version DESC'),
                panel('Âge des prédictions · minutes',"SELECT source,generated,round(extract(epoch from now()-generated)/60) AS minutes FROM monitoring.sc_publications WHERE source IN ('Durées','Retards','Prévisions')"))
            def trend(title,fields,model):
                return line(title,'SELECT trained AS time,'+fields+runs+" WHERE model='"+model+"' ORDER BY 1")
            row(trend('Retards · exactitude et référence','accuracy,baseline_accuracy','Delay-Classification'),
                trend('Classe positive · rappel, précision, F1','recall,precision_score,f1','Delay-Classification'))
            row(trend('Discrimination · ROC et PR','roc_auc,pr_auc','Delay-Classification'),
                trend('Durée · R²','r2','Delivery-Regression'))
            row(trend('Durée · erreurs en jours','mae,rmse,baseline_mae,promise_mae','Delivery-Regression'),
                trend('Demande · commandes par jour','mae,rmse,baseline_mae,selected_mae','Demand-Forecasting'))
            row(panel('Historique MLflow · scores sur tests historiques','SELECT model,version,trained,status,seconds,accuracy,f1,roc_auc,mae,rmse,r2,method,run_id'+runs+' ORDER BY trained DESC'))
        if uid=='sc-infra':
            latest=infra+' WHERE sampled=(SELECT max(sampled)'+infra+')'
            row(stat('Conteneurs démarrés',"count(*) filter(where state like 'running%')"+latest),
                stat('CPU cumulé · 100 % par cœur','sum(cpu)'+latest,'percent'),
                stat('RAM max · % limite conteneur','max(ram)'+latest,'percent',blue,'gauge'),
                stat('Disque données utilisé','max(disk_pct)'+latest,'percent',blue,'gauge'),h=5)
            row(line('CPU · % par cœur','SELECT sampled AS time,service AS metric,cpu'+infra+' ORDER BY 1','percent'),
                line('RAM · % de la limite Docker','SELECT sampled AS time,service AS metric,ram'+infra+' ORDER BY 1','percent'))
            row(panel('État Docker · running seul ne prouve pas la disponibilité applicative','SELECT service,state,cpu,ram,sampled'+latest+' ORDER BY service'),
                line('Occupation du volume de données','SELECT sampled AS time,max(disk_pct) disque'+infra+' GROUP BY 1 ORDER BY 1','percent'))
        for p in panels:
            if p['title']=='Dernier cycle rapide':
                p['fieldConfig']['defaults']['mappings']=[dict(type='value',options={
                    '1':dict(text='Succès',color=green),'2':dict(text='En cours',color=blue),
                    '0':dict(text='À vérifier',color=orange)})]
            if p['title'].startswith('Débit validé'):
                p['fieldConfig']['defaults']['custom'].update(lineWidth=0,pointSize=9,fillOpacity=0)
            if p['title'] in ['Échecs','Échecs MLflow','Attentes en échec','Rejets','En quarantaine','Pics détectés','Pics']:
                p['fieldConfig']['defaults'].update(color=dict(mode='thresholds'),thresholds=dict(
                    mode='absolute',steps=[dict(value=None,color=green),dict(value=1,color=red if 'Échecs' in p['title'] else orange)]))
        links=[dict(type='link',title=title,url='/d/'+key+'/supply-chain',targetBlank=False)
               for key,title in zip(names,['Flux','Qualité','Anomalies','Pipeline','MLOps','Opérations','Infrastructure']) if key!=uid]
        all_boards[uid]=dict(uid=uid,title=name,schemaVersion=39,timezone='utc',style='dark',
           description='Olist • Traitement périodique 15 min. Télémétrie 10 min. Horodatages UTC. Les compteurs sont cumulatifs.',
           time={'from':'now-14d','to':'now'},refresh='1m',links=links,panels=panels,tags=['Supply Chain'])
    for uid,board in all_boards.items():
        (folder/(uid+'.json')).write_text(json.dumps(board,indent=2)+'\n')
        print(uid,len(board['panels']))
