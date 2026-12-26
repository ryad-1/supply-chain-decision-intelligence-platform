# Atlas des dashboards

Les liens ouvrent les instances locales. Les captures Edge montrent les sections successives, avec un léger recouvrement. Les identifiants de graphiques existants et leurs UUID Superset ont été contrôlés.

[Filtre SP](screens/filtered-SP.png) · [Carte du Brésil](screens/br-SP.png) · [Filtrage croisé HIGH](screens/priority.png)

## [Supply Chain - Executive Overview](http://localhost:8088/superset/dashboard/1/) · 15

[Vue 1](screens/1-0.png) · [Vue 2](screens/1-740.png) · [Vue 3](screens/1-1480.png) · [Vue 4](screens/1-2220.png)

Identifiant | Élément | Origine
---|---|---
1 | Total Orders | Conservé
2 | Delivery Rate (%) | Conservé
3 | Late Delivery Rate (%) | Conservé
4 | Average Delivery Time (Days) | Conservé
5 | Customer Satisfaction (/5) | Conservé
6 | Total Product Value (BRL) | Conservé
7 | Monthly Order Evolution | Conservé
8 | Late Delivery Rate by State | Conservé
9 | Order status by state · delivered | Conservé
10 | Product sales by state (BRL) | Conservé
31 | Retards dans le temps (%) | Ajouté
32 | Statut des commandes | Ajouté
33 | États à surveiller · ≥ 100 livraisons | Ajouté
34 | Portefeuille vendeurs | Ajouté
35 | Interventions prioritaires | Ajouté

## [Supply Chain - Logistics Performance](http://localhost:8088/superset/dashboard/3/) · 13

[Vue 1](screens/3-0.png) · [Vue 2](screens/3-740.png) · [Vue 3](screens/3-1480.png) · [Vue 4](screens/3-2220.png)

Identifiant | Élément | Origine
---|---|---
11 | Delivery delays (%) | Conservé
12 | Delivery time by destination (days) | Conservé
13 | Cancellations by month | Conservé
14 | Route volume by origin | Conservé
36 | Durée réelle · j | Ajouté
37 | Promesse moyenne · j | Ajouté
38 | Retards · % | Ajouté
39 | Durée de livraison | Ajouté
40 | Promesse et durée réelle · jours | Ajouté
41 | Retards dans le temps (%) | Ajouté
42 | Préparation et transport · jours | Ajouté
43 | Trajets à risque · ≥ 100 livraisons | Ajouté
44 | Étapes par destination · jours | Ajouté

## [Supply Chain - Seller Scoring](http://localhost:8088/superset/dashboard/4/) · 13

[Vue 1](screens/4-0.png) · [Vue 2](screens/4-740.png) · [Vue 3](screens/4-1480.png) · [Vue 4](screens/4-2220.png) · [Vue 5](screens/4-2960.png)

Identifiant | Élément | Origine
---|---|---
15 | Seller portfolio | Conservé
16 | Eligible sellers by state | Conservé
17 | Mean score of eligible sellers | Conservé
18 | Late seller orders (%) | Conservé
45 | Vendeurs | Ajouté
46 | Éligibles | Ajouté
47 | Score moyen · /100 | Ajouté
48 | À risque | Ajouté
49 | Scores éligibles · tranches de 5 pts | Ajouté
50 | Critères moyens · /100 | Ajouté
51 | Top 10 · score sur 100 | Ajouté
52 | Vendeurs à accompagner | Ajouté
53 | Fiche vendeurs · recherche par identifiant | Ajouté

## [Supply Chain - Geographic Analysis](http://localhost:8088/superset/dashboard/5/) · 9

[Vue 1](screens/5-0.png) · [Vue 2](screens/5-740.png) · [Vue 3](screens/5-1480.png) · [Vue 4](screens/5-2220.png)

Identifiant | Élément | Origine
---|---|---
19 | Orders by destination | Conservé
20 | Route distance (km) | Conservé
21 | Cities by order volume | Conservé
22 | Late routes (%) | Conservé
54 | Commandes par État · Brésil | Ajouté
55 | Retard par destination (%) | Ajouté
56 | Délai moyen · jours | Ajouté
57 | Principaux flux · couples commande-vendeur | Ajouté
58 | Retards (%) · vendeur × destination | Ajouté

## [Supply Chain - Predictive Analytics](http://localhost:8088/superset/dashboard/6/) · 10

[Vue 1](screens/6-0.png) · [Vue 2](screens/6-740.png) · [Vue 3](screens/6-1480.png) · [Vue 4](screens/6-2220.png)

Identifiant | Élément | Origine
---|---|---
23 | Predicted risk (%) | Conservé
24 | Observed delays (%) | Conservé
25 | Absolute error (days) | Conservé
26 | Seven-day outlook | Conservé
59 | Scores de retard · borne basse (%) | Ajouté
60 | Calibration · classes de 5 points | Ajouté
61 | Durées sur le test · par jour réel | Ajouté
62 | Résidus · prévu − réel par tranche de 2 j | Ajouté
63 | Demande · historique et horizon 7 jours | Ajouté
64 | Horizon · seule J+1 est observée | Ajouté

## [Supply Chain - Recommendations](http://localhost:8088/superset/dashboard/7/) · 9

[Vue 1](screens/7-0.png) · [Vue 2](screens/7-740.png) · [Vue 3](screens/7-1480.png) · [Vue 4](screens/7-2220.png)

Identifiant | Élément | Origine
---|---|---
27 | Actions by priority | Conservé
28 | Actions by rule | Conservé
29 | Entities by type | Conservé
30 | Action queue | Conservé
65 | Recommandations | Ajouté
66 | Priorité haute | Ajouté
67 | Entités | Ajouté
68 | Interventions prioritaires | Ajouté
69 | Registre des décisions | Ajouté

## [Supply Chain — Business Decision Center](http://localhost:8088/superset/dashboard/8/) · 23

[Vue 1](screens/8-0.png) · [Vue 2](screens/8-740.png) · [Vue 3](screens/8-1480.png) · [Vue 4](screens/8-2220.png) · [Vue 5](screens/8-2960.png) · [Vue 6](screens/8-3700.png) · [Vue 7](screens/8-4440.png)

Identifiant | Élément | Origine
---|---|---
70 | Commandes | Ajouté
71 | Produits · BRL | Ajouté
72 | Panier produits · BRL | Ajouté
73 | Évolution des commandes | Ajouté
74 | Ventes produits · BRL | Ajouté
75 | Top catégories · BRL | Ajouté
76 | Activité par destination | Ajouté
77 | Livraison · % | Ajouté
78 | Retards · % | Ajouté
79 | Annulation · % | Ajouté
80 | Délai moyen · j | Ajouté
81 | Satisfaction · /5 | Ajouté
82 | Retards dans le temps (%) | Ajouté
83 | Délai moyen · jours | Ajouté
84 | États à surveiller · ≥ 100 livraisons | Ajouté
85 | Trajets à risque · ≥ 100 livraisons | Ajouté
86 | Vendeurs à accompagner | Ajouté
87 | Pics du flux Olist | Ajouté
88 | Portefeuille vendeurs | Ajouté
89 | Priorités à traiter | Ajouté
90 | Plan d’action | Ajouté
91 | Demande · historique et horizon 7 jours | Ajouté
92 | Horizon · seule J+1 est observée | Ajouté

## [Supply Chain — Machine Learning Performance](http://localhost:8088/superset/dashboard/9/) · 30

[Vue 1](screens/9-0.png) · [Vue 2](screens/9-740.png) · [Vue 3](screens/9-1480.png) · [Vue 4](screens/9-2220.png) · [Vue 5](screens/9-2960.png) · [Vue 6](screens/9-3700.png) · [Vue 7](screens/9-4440.png)

Identifiant | Élément | Origine
---|---|---
93 | Accuracy | Ajouté
94 | Précision | Ajouté
95 | Rappel | Ajouté
96 | F1-score | Ajouté
97 | ROC AUC | Ajouté
98 | PR AUC | Ajouté
99 | Confusion · volume des commandes | Ajouté
100 | Exactitude vs toujours ponctuel | Ajouté
101 | ROC · sensibilité (%) selon FP (%) | Ajouté
102 | Précision (%) selon rappel (%) | Ajouté
103 | Scores de retard · borne basse (%) | Ajouté
104 | Calibration · classes de 5 points | Ajouté
105 | MAE · j | Ajouté
106 | RMSE · j | Ajouté
107 | R² | Ajouté
108 | MAE moyenne train · j | Ajouté
109 | MAE promesse · j | Ajouté
110 | Durées sur le test · par jour réel | Ajouté
111 | Résidus · prévu − réel par tranche de 2 j | Ajouté
112 | Erreur absolue par État · j | Ajouté
113 | Biais de prédiction par État (%) | Ajouté
114 | MAE forêt · cmd/j | Ajouté
115 | RMSE forêt | Ajouté
116 | MAE saisonnière | Ajouté
117 | RMSE saisonnière | Ajouté
118 | MAE par origine · commandes/j | Ajouté
119 | Demande · historique et horizon 7 jours | Ajouté
120 | Test saisonnier par horizon · commandes | Ajouté
121 | Horizon · seule J+1 est observée | Ajouté
122 | Versions publiées · MLflow | Ajouté

## [Anomaly Detection Monitoring](http://localhost:3011/d/sc-anomaly/supply-chain) · 8

[Vue 1](screens/sc-anomaly-0.png) · [Vue 2](screens/sc-anomaly-740.png)

Identifiant | Élément | Origine
---|---|---
1 | Pics | Ajouté
2 | Heures actives | Ajouté
3 | Volume maximal / h | Ajouté
4 | Z-score maximal | Ajouté
5 | Volumes Olist · temps relatif à la dernière heure active | Ajouté
6 | Écart normalisé · temps relatif | Ajouté
7 | Pics sur créations · heure métier Olist | Ajouté
8 | Diagnostic · 20 fenêtres actives précédentes, minimum 5 créations et z ≥ 3 | Ajouté

## [Qualité et publication](http://localhost:3011/d/sc-health/supply-chain) · 14

[Vue 1](screens/sc-health-0.png) · [Vue 2](screens/sc-health-740.png)

Identifiant | Élément | Origine
---|---|---
1 | Âge de publication | Conservé
2 | Tables en échec GX | Conservé
3 | En quarantaine | Conservé
4 | Connexions PostgreSQL | Conservé
5 | Bilan Bronze → Silver · dernier succès publié | Conservé
6 | Lignes Bronze | Ajouté
7 | Valides Silver | Ajouté
8 | Doublons isolés | Ajouté
9 | Conformité hors doublons | Ajouté
10 | Dernier rapport GX réussi | Ajouté
11 | Attentes GX évaluées | Ajouté
12 | Attentes en échec | Ajouté
13 | Contrôles GX · rapports finaux | Ajouté
14 | Bilan des règles · rapports finaux | Ajouté

## [Infrastructure Monitoring](http://localhost:3011/d/sc-infra/supply-chain) · 8

[Vue 1](screens/sc-infra-0.png) · [Vue 2](screens/sc-infra-740.png)

Identifiant | Élément | Origine
---|---|---
1 | Conteneurs démarrés | Ajouté
2 | CPU cumulé · 100 % par cœur | Ajouté
3 | RAM max · % limite conteneur | Ajouté
4 | Disque données utilisé | Ajouté
5 | CPU · % par cœur | Ajouté
6 | RAM · % de la limite Docker | Ajouté
7 | État Docker · running seul ne prouve pas la disponibilité applicative | Ajouté
8 | Occupation du volume de données | Ajouté

## [Supply Chain — Business Operations Live](http://localhost:3011/d/sc-live/supply-chain) · 12

[Vue 1](screens/sc-live-0.png) · [Vue 2](screens/sc-live-740.png)

Identifiant | Élément | Origine
---|---|---
1 | Créées | Ajouté
2 | Approuvées | Ajouté
3 | Expédiées | Ajouté
4 | Livrées | Ajouté
5 | Dernière publication · UTC | Ajouté
6 | Fraîcheur · cycle de 15 min | Ajouté
7 | Dernier cycle rapide | Ajouté
8 | Collecte technique · 10 min | Ajouté
9 | Débit validé · événements/min par type | Ajouté
10 | Derniers événements · réception / métier | Ajouté
11 | Pics sur créations · heure métier Olist | Ajouté
12 | Actions du flux · revue humaine | Ajouté

## [Supply Chain — MLOps Monitoring Center](http://localhost:3011/d/sc-mlops/supply-chain) · 13

[Vue 1](screens/sc-mlops-0.png) · [Vue 2](screens/sc-mlops-740.png) · [Vue 3](screens/sc-mlops-1480.png)

Identifiant | Élément | Origine
---|---|---
1 | Modèles enregistrés | Ajouté
2 | Dernier entraînement | Ajouté
3 | Versions au registre | Ajouté
4 | Échecs MLflow | Ajouté
5 | Dernières versions enregistrées | Ajouté
6 | Âge des prédictions · minutes | Ajouté
7 | Retards · exactitude et référence | Ajouté
8 | Classe positive · rappel, précision, F1 | Ajouté
9 | Discrimination · ROC et PR | Ajouté
10 | Durée · R² | Ajouté
11 | Durée · erreurs en jours | Ajouté
12 | Demande · commandes par jour | Ajouté
13 | Historique MLflow · scores sur tests historiques | Ajouté

## [Pipeline Monitoring](http://localhost:3011/d/sc-pipeline/supply-chain) · 8

[Vue 1](screens/sc-pipeline-0.png) · [Vue 2](screens/sc-pipeline-740.png)

Identifiant | Élément | Origine
---|---|---
1 | Exécutions réussies | Ajouté
2 | Échecs | Ajouté
3 | Dernier succès | Ajouté
4 | Âge du flux publié | Ajouté
5 | État Airflow au dernier relevé | Ajouté
6 | Publications · lignes et fraîcheur | Ajouté
7 | Durée des DAG terminés · secondes | Ajouté
8 | Journal des exécutions | Ajouté

## [Flux et anomalies](http://localhost:3011/d/sc-stream/supply-chain) · 17

[Vue 1](screens/sc-stream-0.png) · [Vue 2](screens/sc-stream-740.png) · [Vue 3](screens/sc-stream-1480.png)

Identifiant | Élément | Origine
---|---|---
1 | Messages Kafka lus | Conservé
2 | Événements uniques | Conservé
3 | Commandes créées | Conservé
4 | Pics détectés | Conservé
5 | Créations par heure active · horloge de rejeu | Conservé
6 | Anomalies · dates Olist (UTC) | Conservé
7 | Réception Kafka · événements validés par minute | Conservé
8 | Traitements · valides et rejets | Ajouté
9 | Rejets | Ajouté
10 | Dernier lot · latence moyenne Kafka → Silver | Ajouté
11 | Pic de débit · événements/min | Ajouté
12 | Dernière réception Kafka · UTC | Ajouté
13 | Dernière publication · UTC | Ajouté
14 | Débit validé · événements/min par type | Ajouté
15 | Offsets validés · prochain offset par partition | Ajouté
16 | Répartition des événements validés | Ajouté
17 | Derniers événements · réception / métier | Ajouté
