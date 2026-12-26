# Procès-verbal de validation locale

Le 26 décembre 2026 sur Docker Desktop, le DAG supply_chain_decision_intelligence a terminé les 23 tâches du run validation_20261226. Le relevé task_instance confirme 22 succès le 21 décembre et 23 le 26. Déclenché à 19 h 58 UTC, il a terminé vers 20 h 34 UTC, avec une interruption de heartbeat de 720 secondes suivie d'une reprise automatique. Ce temps ne constitue pas une mesure de performance nominale.

## Tests automatisés

Les cinq cas unittest couvrent le tri et les événements facultatifs, le rejeu à fichier identique et la collision, la protection du .env, les entrées ML et le contrat de publication avec les poids métier. La commande `python scripts/integration.py --olist 255 --fixtures 12 --wait` a terminé avec le code 0. Chaque script ci-dessous a retourné 0 dans le conteneur Spark.

Script dans tests/integration | Contrôle observé
---|---
test_bronze_batch | 1 550 922 lignes et métadonnées de provenance sur neuf sources
test_bronze_streaming | 267 positions Kafka uniques, 255 Olist et 12 tests
test_decision_intelligence | sept horizons, 53 fenêtres actives, deux anomalies, règles et clés des recommandations
test_delivery_models | deux modèles rechargés sur échantillon et trois versions de chacun dans le registre
test_event_parser | parsing des 255 événements Olist et contrôle des champs
test_gold_batch | clés et montant de 13 591 643,70 BRL identique dans Silver, faits articles et faits commandes
test_gold_olap | commandes, jours, ventes et niveaux globaux des deux cubes
test_gold_reconciliation | 392 856 identifiants, 255 recouvrements, zéro conflit, zéro manquant et zéro doublon
test_great_expectations | détection attendue des trois violations injectées
test_postgres_connection | lecture et écriture JDBC dans monitoring.connection_test
test_quality_engine | sept attentes satisfaites sur les commandes
test_seller_geospatial | 3 095 vendeurs, éligibilité, distances et cardinalité des trajets
test_silver_streaming | 255 événements, 12 rejets, absence de chevauchement sur les positions
test_spark_delta | écriture, relecture de trois lignes et historique Delta
test_spark_kafka | lecture des 30 messages encore retenus, partitions et en-têtes

Les journaux de chaque script sont sous logs/integration et ne sont pas versionnés car certains contiennent des échantillons. Les données JDBC de test restent séparées des vues métier. Les montages Compose renforcés ont été testés séparément et appliqués après cette suite.

## Du producteur à l'écran

Les fichiers 226 à 255 produits par replay_orders.py ont été transmis par les groupes NiFi existants. Les trente statuts ORDER_APPROVED du lot apparaissent à 19 h 58 UTC dans monitoring.event_flow et sur la [capture Grafana](sc-stream.png). Les douze contrôles GX du micro-lot 2 sont positifs. La version 5 de la réconciliation met à jour 30 drapeaux de provenance sans insertion. Le nombre de créations reste 153.

Partition | Offset initial inclus | Offset final exclu | Messages
---|---:|---:|---:
0 | 68 | 77 | 9
1 | 95 | 110 | 15
2 | 74 | 80 | 6

Après expiration des anciens segments, le broker contient seulement ces 30 messages. Les positions finales cumulées valent 267. La conservation de 267 messages dans Bronze illustre l'importance de préserver le lakehouse et les checkpoints.

La transaction de publication a validé les comptages, puis vidé staging. Les 27 recommandations restent à examiner. Les contrôles SQL ont rapproché montants, commandes, retards, sorties des modèles et événements. Les comptes de lecture contrôlés ne possèdent pas les droits d'écriture sur les tables métier.

Le script dashboards/check_superset.py vérifie les requêtes enregistrées, les composants des six layouts et le filtrage SP. La requête mensuelle restitue 99 441 commandes cumulées. Le test Superset utilise les API de l'application. Le contrôle visuel Edge porte sur Grafana. Les douze cibles Grafana sont interrogeables et les trois règles se sont rétablies après la publication. La notification hors application n'a pas été testée ni configurée.

## Vérification du rejeu sans nouveau message

Après la suite autonome, le conteneur Spark a été recréé avec les montages restreints. Le premier cycle automatique de supply_chain_speed a validé ses sept tâches. Le job de réconciliation a trouvé zéro observation nouvelle et zéro conflit. Le journal Delta unifié reste à la version 5. Les valeurs des 15 tables contrôlées sont identiques avant et après publication, hors champs techniques. La comparaison ci-dessous est réservée à un cycle pendant lequel les entrées restent fixes.

```powershell
$avant = python -B scripts/signature.py
# Attendre un cycle complet, y compris le commit de publish.
$apres = python -B scripts/signature.py
Compare-Object $avant $apres
```

## Périmètre

La restauration dans de nouveaux volumes et un sinistre complet n'ont pas été simulés. Ne pas appliquer les comptages fixes Olist à un autre jeu de données. La précision ML, le débit soutenu et la haute disponibilité constituent des sujets distincts de ces contrôles fonctionnels.
