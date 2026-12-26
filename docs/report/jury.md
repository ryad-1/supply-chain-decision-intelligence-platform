# Démonstration en huit minutes

Utiliser [l’atlas des 15 dashboards](atlas.md) pour la navigation ou [les captures hors ligne](screens/) en cas d’indisponibilité de Docker.

## 1. Expliquer le périmètre en une minute

Ouvrir [le schéma](../architecture/architecture.md). Montrer un CSV de commandes et un fichier de statut sans exposer les identifiants. Expliquer que NiFi transfère les données, Kafka absorbe les interruptions et Delta conserve le détail. Les commandes et les lignes d'articles n'ont pas le même grain.

## 2. Lire les indicateurs en deux minutes

Commencer par [Business Decision Center](http://localhost:8088/superset/dashboard/8/). Le panier produits de 136,68 BRL exclut le fret. Filtrer Destination sur SP et appliquer. Les cartes passent à 41 746 commandes et 124,63 BRL par commande. Le filtre de catégorie concerne les ventes articles. Il ne modifie pas les KPI globaux au grain commande. Effacer les filtres.

Dans Superset, ouvrir Executive Overview. Vérifier 99 441 commandes, 97,02 % de livraisons et 6,77 % de retard sur 96 470 livraisons évaluables. Montrer la série mensuelle. Passer dans Geographic Analysis, choisir SP dans Customer State et retrouver 41 746 commandes. Réinitialiser le filtre. Ouvrir Logistics Performance et expliquer la différence entre trajet vendeur et commande.

Dans Seller Scoring, distinguer les 1 270 vendeurs éligibles du portefeuille total de 3 095. Dans Recommendations, cliquer sur la part rouge HIGH. Les trois cartes affichent 15 sur le relevé du 26 décembre. Examiner la règle et l'action proposée. Le résultat est une file de décisions humaines.

## 3. Montrer le rejeu en deux minutes

[Capture des événements et anomalies](sc-stream.png) · [Capture du bilan qualité](sc-health.png)

Préparer le cycle avant l'exposé. Le DAG rapide s'exécute toutes les quinze minutes une fois activé. Ne pas promettre une actualisation instantanée. Le test du 26 décembre est reproductible en comparant les journaux Airflow et la table monitoring.event_flow.

```powershell
docker compose --profile ingestion up -d kafka nifi
docker exec supply-chain-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic orders.events
$start = (Get-ChildItem data/landing/streaming -Filter '*.json' | Sort-Object Name | Select-Object -Last 1).Name
python src/ingestion/streaming/replay_orders.py --start ([int]$start.Substring(0,9)) --limit 10 --rate 2
docker exec supply-chain-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic orders.events
```

Cette commande suppose une série de fichiers numérotés déjà présente. Attendre la prise en charge NiFi puis les dix nouveaux offsets. Pour demander un cycle manuel pendant que le DAG rapide est actif et libre, utiliser `docker exec supply-chain-airflow airflow dags trigger supply_chain_speed`. Attendre la tâche publish puis le relevé sc_observability. Ouvrir [Business Operations Live](http://localhost:3011/d/sc-live/supply-chain). Comparer les heures de réception Kafka et les dates métier Olist. Une anomalie nécessite un pic de créations. Vérifier les rejets dans Qualité et publication, puis le z-score dans Anomaly Detection Monitoring.

## 4. Discuter les modèles en deux minutes

Dans [Machine Learning Performance](http://localhost:8088/superset/dashboard/9/), montrer la matrice de confusion et les 2 228 faux positifs contre 111 vrais positifs. Passer à [MLOps Monitoring Center](http://localhost:3011/d/sc-mlops/supply-chain). La stabilité des métriques sur trois versions du même jeu de test ne prouve pas l'absence de dérive.

Ouvrir Predictive Analytics puis MLflow. Comparer probabilité et fréquence observée. Expliquer pourquoi 81 % d'exactitude ne suffit pas lorsque 95,74 % des commandes de test sont ponctuelles. Présenter les erreurs de durée, puis les deux origines de prévision estivales. La méthode sélectionnée reprend la semaine précédente. Les sept jours affichés se rapportent au jeu historique de 2018.

## 5. Conclure en une minute

Dans Airflow, montrer la validation avant publication, la transaction JDBC et la reprise sur checkpoint. Citer les limites de l'instance mono-machine, le faible volume final et l'absence de notification externe. Si le calcul est encore en cours, conserver le dernier instantané validé et afficher sa date. Ne pas confondre l'heure du rejeu avec celle des achats.
