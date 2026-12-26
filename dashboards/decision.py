"""Executed after the Superset client bootstrap in scripts/visuals.py."""
from superset.models.core import Database
with app.app_context():
    database = db.session.query(Database).filter_by(database_name='Supply Chain Lakehouse').one()
    dbid=database.id
    datasets={t.table_name:t.id for t in db.session.query(SqlaTable).filter_by(database_id=dbid)}
    boards_by_name={d.dashboard_title:d.id for d in db.session.query(Dashboard)}
    existing={s.slice_name:s.id for s in db.session.query(Slice)}
    before={d.id:[(s.id,s.slice_name,s.datasource.table_name) for s in sorted(d.slices,key=lambda x:x.id)]
            for d in db.session.query(Dashboard)}
    legacy={s.id:json.loads(s.params) for s in db.session.query(Slice)}

for tbl in 'activity categories sellers risk top routes regions priority test curves metrics origins demand horizon'.split():
    key='sc_'+tbl
    if key not in datasets:
        datasets[key]=api('POST','dataset/',dict(database=dbid,table_name=key,schema='analytics'))['id']

titles=['Executive Overview','Logistics Performance','Seller Scoring','Geographic Analysis',
        'Predictive Analytics','Recommendations','Business Decision Center','Machine Learning Performance']
ids=[]
for i,t in enumerate(titles):
    title=('Supply Chain - ' if i<6 else 'Supply Chain — ')+t
    ids.append(boards_by_name[title] if title in boards_by_name else api('POST','dashboard/',dict(dashboard_title=title))['id'])
print('DASHBOARDS',ids,flush=True)

def k(title,t,sql,fmt=',.0f'): return (title,t,'kpi','',{'Valeur':sql},fmt,1)
def plot(title,t,x,measures,kind='bar',limit=30,fmt=',.2f'):
    return (title,t,kind,x,measures,fmt,limit)
def table(title,t,cols,order='COUNT(*)',limit=100):
    return plot(title,t,cols,{'N':order},'table',limit)
A='sc_activity'
S='sc_sellers'
R='recommendations'
T='sc_test'
M='sc_metrics'
C='count(*)'
L='100*avg(is_late)'
D='avg(delivery_days)'
V='sum(total_product_value)'
def trend(title,m):return plot(title,A,'month_start',m,'line',60)
def period(title,m):return plot(title,'sc_demand','day',m,'line',60)
def region():return plot('États à surveiller · ≥ 100 livraisons','sc_regions','customer_state',{'Retard %':'max(rate)'},limit=10)
def risk():return table('Vendeurs à accompagner','sc_risk','seller_state seller_id seller_score late_rate_pct avg_review_score','max(late_rate_pct)')
def routes():return plot('Trajets à risque · ≥ 100 livraisons','sc_routes','route',{'Retard %':'max(late_rate_pct)'},limit=10)
def actions():return table('Interventions prioritaires','sc_priority','rule_id entity_id metric_name metric_value recommended_action')
def history():return period('Demande · historique et horizon 7 jours',{'Observé':'sum(order_count)','Prévu':'sum(predicted_orders)'})
def horizon():return table('Horizon · seule J+1 est observée','sc_horizon','horizon_day forecast_date predicted_orders order_count error_orders','-max(horizon_day)')
def calibration():return plot('Calibration · classes de 5 points',T,'risk_band',{'Score %':'100*avg(late_probability)','Observé %':'100*avg(actual_is_late)'},'line')
def distribution():return plot('Scores de retard · borne basse (%)',T,'risk_band',{'Commandes':C})
def error():return plot('Résidus · prévu − réel par tranche de 2 j',T,'error_band',{'Commandes':C},limit=100)
def actual():return plot('Durées sur le test · par jour réel',T,'actual_day',{'Prédit (j)':'avg(predicted_delivery_days)','Réel (j)':'avg(actual_delivery_days)'},'line',150)
def status():return plot('Statut des commandes',A,'order_status',{'Commandes':C},'pie')
def seller():return plot('Portefeuille vendeurs',S,'seller_category',{'Vendeurs':C},'pie')
def delays():return trend('Retards dans le temps (%)',{'Retards':L})
def metric(title,key,model='Delay-Classification',fmt='.3f'):
    return k(title,M,f"max({key}) FILTER (WHERE model='{model}')",fmt)
def reg(title,key):return metric(title,key,'Delivery-Regression')
def demand(title,key):return metric(title,key,'Demand-Forecasting')

# Numbers refer to the order of the original objects on each dashboard.
sections=[
 [('01   /   Repères · Olist 2016–2018',[[1,2,3],[4,5,6],[7,8],[9,10]]),
  ('02   /   Fiabilité et décisions',[[delays(),status()],[region(),seller()],[actions()]])],
 [('01   /   Délais et promesse',[[k('Durée réelle · j',A,D,'.2f'),k('Promesse moyenne · j',A,'avg(estimated_delivery_days) FILTER (WHERE delivery_days IS NOT NULL)','.2f'),k('Retards · %',A,L,'.2f')],
  [plot('Durée de livraison',A,'duration_band',{'Commandes':C}),trend('Promesse et durée réelle · jours',{'Promis':'avg(estimated_delivery_days) FILTER (WHERE delivery_days IS NOT NULL)','Réel':D})],
  [delays(),trend('Préparation et transport · jours',{'Préparation':'avg(seller_preparation_days)','Transport':'avg(transport_days)'})]]),
  ('02   /   Goulots et trajets',[[1,2],[3,4],[routes(),plot('Étapes par destination · jours',A,'customer_state',{'Préparation':'avg(seller_preparation_days)','Transport':'avg(transport_days)'})]])],
 [('01   /   Couverture du scoring',[[k('Vendeurs',S,C),k('Éligibles',S,'count(*) filter(where is_eligible)'),k('Score moyen · /100',S,'avg(seller_score) filter(where is_eligible)','.2f'),k('À risque',S,"count(*) filter(where seller_category='AT_RISK')")],
  [1,plot('Scores éligibles · tranches de 5 pts','sc_top','score_band',{'Vendeurs':C})],[2,3],[4,plot('Critères moyens · /100','sc_top','seller_category',{n:'avg('+c+'_score)' for n,c in zip(['Ponctualité','Livraison','Avis','Préparation'],['on_time','delivery','satisfaction','preparation'])})]]),
  ('02   /   Classements et détail',[[table('Top 10 · score sur 100','sc_top','seller_id seller_state seller_score total_orders','max(seller_score)',10)],[risk()],[table('Fiche vendeurs · recherche par identifiant',S,'seller_id seller_state seller_city seller_category seller_score total_orders late_rate_pct avg_review_score','max(total_orders)',5000)]])],
 [('01   /   Brésil · survoler les États',[[plot('Commandes par État · Brésil',A,'iso',{'Commandes':C},'country_map'),1],
 [plot('Retard par destination (%)',A,'customer_state',{'Retards':L}),plot('Délai moyen · jours',A,'customer_state',{'Jours':D})],[2,3]]),
 ('02   /   Réseau logistique',[[4,plot('Principaux flux · couples commande-vendeur','sc_routes','route',{'Trajets':'sum(total_routes)'},limit=12)],
 [plot('Retards (%) · vendeur × destination','route_performance','seller_state customer_state',{'Retard %':'100.0*sum(late_routes)/nullif(sum(evaluable_deliveries),0)'},'heatmap',800)]])],
 [('01   /   Test historique · faible précision, aucune décision automatique',[[1,2],[distribution(),calibration()],[3,actual()],[error(),4]]),
 ('02   /   Demande · historique incomplet en octobre 2018',[[history(),horizon()]])],
 [('01   /   File de décision',[[k('Recommandations',R,C),k('Priorité haute',R,"count(*) filter(where priority='HIGH')"),k('Entités',R,'count(distinct (entity_type,entity_id))')],[1,2],[3,4]]),
 ('02   /   Motifs et actions',[[actions()],[table('Registre des décisions',R,'priority status rule_id entity_type entity_id metric_name metric_value recommended_action',limit=2000)]])],
 [('01   /   Activité commerciale · Olist',[[k('Commandes',A,C),k('Produits · BRL',A,V,',.2f'),k('Panier produits · BRL',A,V+'/count(*)',',.2f')],
 [trend('Évolution des commandes',{'Commandes':C}),trend('Ventes produits · BRL',{'Produits':V})],
 [plot('Top catégories · BRL','sc_categories','category',{'Produits':V},limit=8),plot('Activité par destination',A,'customer_state',{'Commandes':C})]]),
 ('02   /   Performance opérationnelle',[[k('Livraison · %',A,"100.0*count(*) filter(where order_status='delivered')/count(*)",'.2f'),k('Retards · %',A,L,'.2f'),k('Annulation · %',A,"100.0*count(*) filter(where order_status='canceled')/count(*)",'.2f')],
 [k('Délai moyen · j',A,D,'.2f'),k('Satisfaction · /5',A,'avg(average_review_score)','.2f')],
 [delays(),trend('Délai moyen · jours',{'Jours':D})]]),
 ('03   /   Risques · historique complet, sans ciblage ML individuel',[[region(),routes()],[risk(),table('Pics du flux Olist','detected_anomalies','window_start event_count baseline_mean z_score')],[seller(),plot('Priorités à traiter',R,'priority',{'Actions':C},'pie')]]),
 ('04   /   Actions proposées · revue humaine',[[table('Plan d’action',R,'priority rule_id entity_id metric_name metric_value recommended_action')],[history(),horizon()]])],
 [('01   /   Retards · modèle expérimental, faux positifs nombreux',[
 [metric(n,c) for n,c in [('Accuracy','accuracy'),('Précision','precision_score'),('Rappel','recall')]],
 [metric(n,c) for n,c in [('F1-score','f1'),('ROC AUC','roc_auc'),('PR AUC','pr_auc')]],
 [plot('Confusion · volume des commandes',T,'observed predicted',{'Commandes':C},'heatmap'),plot('Exactitude vs toujours ponctuel',T,'observed',{'Modèle':'avg((actual_is_late=predicted_is_late)::int)','Référence':'avg(1-actual_is_late)'})],
 [plot('ROC · sensibilité (%) selon FP (%)','sc_curves','fpr',{'Rappel':'max(recall)'},'line',110),plot('Précision (%) selon rappel (%)','sc_curves','sensitivity',{'Précision':'max(precision_score)'},'line',110)],
 [distribution(),calibration()]]),
 ('02   /   Durée · R² négatif sur le test',[[reg('MAE · j','mae'),reg('RMSE · j','rmse'),reg('R²','r2')],
 [reg('MAE moyenne train · j','baseline_mae'),reg('MAE promesse · j','promise_mae')],
 [actual(),error()],[plot('Erreur absolue par État · j',T,'customer_state',{'MAE':'avg(absolute_error_days)'}),plot('Biais de prédiction par État (%)',T,'customer_state',{'Sous-estimation':'100*avg((residual<0)::int)','Surestimation':'100*avg((residual>0)::int)'})]]),
 ('03   /   Demande · semaine saisonnière retenue, fin de série peu active',[
 [demand('MAE forêt · cmd/j','mae'),demand('RMSE forêt','rmse'),demand('MAE saisonnière','baseline_mae'),demand('RMSE saisonnière',"(metrics->>'baseline_rmse')::float8")],
 [plot('MAE par origine · commandes/j','sc_origins','origin',{'Forêt':'max(forest)','Saisonnier':'max(seasonal)'}),history()],
 [table('Test saisonnier par horizon · commandes','sc_horizon','horizon_day test_actual seasonal_test seasonal_error','-max(horizon_day)'),horizon()]]),
 ('04   /   Traçabilité · périodes de test',[[table('Versions publiées · MLflow',M,'model algorithm version run_id trained first_day last_day test_size selected_method')]])]
]
