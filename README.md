# Supply Chain Decision Intelligence Platform

![Python](https://img.shields.io/badge/Python-3.12-123451) ![Spark](https://img.shields.io/badge/Spark-4.0-00788e) ![Delta](https://img.shields.io/badge/Delta_Lake-4.0-123451) ![Compose](https://img.shields.io/badge/Docker-Compose-00788e)

**EMSI · Cinquième année · 2026–2027**

Ryad Ghazaouni, Aya Khalil et Malak Lotfi

[Livrables et soutenance](deliverables/LIVRABLES.md) · [Installer](deliverables/01_repository/installation_guide.md) · [Atlas des quinze dashboards](docs/report/atlas.md) · [Déploiement et recette](docs/report/visualisation.md) · [Captures Edge](docs/report/screens/)

Plateforme locale d'analyse des commandes Olist. Les traitements batch et streaming alimentent un lakehouse Delta. PostgreSQL sert les indicateurs de décision et de supervision. Le projet est dimensionné pour Docker Desktop et WSL2 avec environ 8 Go de mémoire Docker.

[État](PROJECT_STATUS.md) · [Résultats des tests](docs/report/validation.md) · [Architecture et reprise](docs/architecture/architecture.md) · [Dictionnaire métier](docs/data_dictionary/README.md) · [Catalogue physique](docs/data_dictionary/catalogue.md) · [Modèles et limites](docs/report/modeles.md) · [Démonstration](docs/report/jury.md)

## Quelles livraisons faut-il examiner ?

Sur 99 441 commandes Olist, 96 478 sont livrées. Parmi les 96 470 livraisons évaluables, 6 534 dépassent la promesse, soit **6,77 %**. Nous rapprochons les commandes des vendeurs et des trajets pour aider le responsable logistique à choisir les dossiers à examiner. Les changements de statut rejoués ne créent aucune vente supplémentaire.

![Architecture de la plateforme](deliverables/06_diagrammes/architecture_globale.svg)

La voie batch lit neuf CSV historiques de 2016 à 2018. La voie rapide rejoue des JSON avec NiFi 2.4 et Kafka 4. Spark Structured Streaming traite les positions disponibles. Dans Delta, Bronze conserve les données reçues, Silver applique le typage et Great Expectations, Gold construit les faits, les cubes et les décisions. Les deux voies Lambda rapprochent les événements par identifiant. Le batch reste la référence financière.

| Usage | Résultat local du 26 décembre 2026 |
|---|---|
| Livraisons | 97,02 % livrées, délai moyen de 12,56 jours, satisfaction de 4,09 sur 5 |
| Vendeurs | 1 270 éligibles sur 3 095, dont trois à risque |
| Géographie | 4 310 couples État et ville, 417 groupes de trajets |
| Anomalies | Deux pics sur 53 heures actives du rejeu |
| Recommandations | 27 dossiers en attente de revue humaine, dont 15 prioritaires |
| Prédiction MLlib et suivi MLflow | F1 de 0,0750 pour le retard. MAE de 4,47 jours pour la durée et R² de −0,113. Prévision saisonnière à sept jours, MAE de 0,29 commande par jour sur une fin de série presque vide |

## Démonstration rapide

1. Ouvrir [Business Decision Center](http://localhost:8088/superset/dashboard/8/) sur l’instance de démonstration. Le filtre SP conserve 41 746 commandes. Effacer le filtre puis vérifier les 15 priorités hautes.
2. Dans [Grafana](http://localhost:3011/d/sc-stream/supply-chain), expliquer les 277 messages cumulés, les 265 événements valides et les 12 rejets de test. Les chiffres évoluent avec les rejeux.
3. Dans [Airflow](http://localhost:8080), distinguer la publication complète du cycle rapide. Dans [MLflow](http://localhost:5001), comparer le modèle aux références avant de proposer une action.

![Centre métier](docs/report/screens/8-0.png)
![Suivi du rejeu](docs/report/screens/sc-stream-0.png)

## Organisation et profils

| Dossier | Rôle |
|---|---|
| `src/` | Ingestion, traitement, qualité, analyses, ML, recommandations et publication |
| `config/` et `docker/` | Groupes NiFi, contrats, règles métier, SQL, provisioning et images |
| `airflow/dags/` | Pipeline manuel, cycle rapide et supervision |
| `dashboards/` | Exports BI, définitions Grafana et contrôle des graphiques |
| `scripts/` et `tests/` | Initialisation, validations, capture et inventaire |
| `docs/` et `deliverables/` | Documentation technique, preuves et remise académique |

Les profils Compose séparent `ingestion` (Kafka, NiFi), `processing` (Spark), `orchestration` (Airflow 2.10.5), `ml` (MLflow 3.17.1), `serving` (PostgreSQL 16, Superset 4.1.2) et `monitoring` (Grafana 11.4). Pour un poste neuf, commencer par le [guide de téléchargement et d’installation](deliverables/01_repository/installation_guide.md).

## Reprendre l'instance existante

PowerShell à la racine du dépôt, Docker Desktop en mode Linux et Python 3.12. Garder le fichier .env et les volumes historiques. Les dépendances Spark, GX et MLflow sont dans les images. Les outils facultatifs de capture et d’inventaire utilisent websocket-client et PyYAML sur l’hôte.

```powershell
docker desktop start
docker compose --profile '*' config -q
docker compose --profile '*' ps -a
docker compose --profile serving --profile monitoring up -d postgres superset grafana
```

Ce mode de consultation utilise les dernières tables publiées. Pour une mise à jour, démarrer les composants de calcul, attendre la santé de Kafka et vérifier le statut des DAG.

```powershell
docker compose --profile ingestion --profile processing --profile ml --profile orchestration up -d kafka spark mlflow airflow
docker exec supply-chain-airflow airflow dags list
docker exec supply-chain-airflow airflow dags pause supply_chain_speed
docker exec supply-chain-airflow airflow dags list-runs -d supply_chain_speed
```

Attendre la fin d'un éventuel cycle rapide. Les fichiers batch doivent être présents dans data/landing/batch et le topic doit contenir des événements Olist. Lancer ensuite le calcul complet.

```powershell
docker exec supply-chain-airflow airflow dags unpause supply_chain_decision_intelligence
docker exec supply-chain-airflow airflow dags trigger supply_chain_decision_intelligence
docker exec supply-chain-airflow airflow dags list-runs -d supply_chain_decision_intelligence
```

Le DAG est manuel pour éviter des réentraînements inutiles. Lancer le cycle rapide après une première publication complète. Il traite les offsets disponibles toutes les 15 minutes, réconcilie les deux couches et publie les sorties de décision sans réentraîner les modèles. Le temps de calcul s'ajoute à la période de collecte.

```powershell
docker compose --profile ingestion up -d nifi
docker exec supply-chain-airflow airflow dags unpause supply_chain_speed
```

Pour ménager la mémoire, arrêter NiFi après transfert et MLflow hors entraînement. Garder Kafka, Spark, Airflow et PostgreSQL pour les cycles rapides. Les commandes stop préservent les données. Ne pas arrêter un service pendant une tâche qui l'utilise.

```powershell
docker compose --profile ingestion --profile ml stop nifi mlflow
docker exec supply-chain-airflow airflow dags pause supply_chain_speed
```

## Interfaces

Interface | Adresse locale | Usage
---|---|---
Superset | http://localhost:8088 | huit dashboards publiés
Grafana | http://localhost:3011 | dossier Supply Chain, alertes et flux
Airflow | http://localhost:8080 | DAG, reprises et journaux
MLflow | http://localhost:5001 | expériences et registre
NiFi | https://localhost:8443/nifi | ingestion à la demande, certificat local
Spark | http://localhost:4042 | uniquement pendant une application
PostgreSQL | localhost:5434 | base supply_chain
Kafka | localhost:9092 | orders.events, accès interne kafka:29092

Les identifiants restent locaux. Grafana utilise admin et SC_GRAFANA_ADMIN_PASSWORD. NiFi lit NIFI_USERNAME et NIFI_PASSWORD. Airflow standalone stocke le secret initial dans le volume Airflow. Conserver les comptes Superset existants.

## Première installation sur une machine vide

Cette procédure concerne uniquement un environnement neuf. Les données et les volumes ne sont pas dans Git. Placer les neuf CSV sous data/raw selon les noms de src/processing/bronze/bronze_batch.py. Le fichier .env est créé exclusivement s'il est absent. Le script db est à usage unique sur une base vierge.

```powershell
python scripts/bootstrap.py env
docker compose --profile '*' build
docker compose --profile serving up -d --wait postgres
python scripts/bootstrap.py db
python scripts/monitoring.py
docker compose --profile ingestion up -d --wait kafka
docker exec supply-chain-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic orders.events --partitions 3 --replication-factor 1
docker compose --profile ingestion up -d nifi
python src/ingestion/streaming/replay_orders.py --start 0 --limit 265 --rate 10
```

Dans NiFi 2.4, importer une seule fois les deux définitions de groupes de config/nifi dans le canevas racine. Activer KAFKA_CONNECTION_SERVICE puis les deux groupes. Contrôler les neuf fichiers de destination et les offsets. Arrêter NiFi après transfert. Suivre les commandes de calcul de la section précédente.

```powershell
docker compose --profile serving up -d superset
docker exec supply-chain-superset superset db upgrade
docker exec -it supply-chain-superset superset fab create-admin
docker exec supply-chain-superset superset init
docker compose --profile monitoring up -d grafana
```

Après publication, exécuter `python scripts/visuals.py --data-only` avec Spark, PostgreSQL, MLflow et Airflow actifs. Sur une base Superset vierge, importer ensuite dashboards/supply-chain.zip dans Superset 4.1.2 avec le mot de passe du compte superset_reader. L'archive exclut les secrets. Sur l'instance historique, le mot de passe de la connexion déjà configurée reste dans les métadonnées Superset. Les scripts suivants utilisent les API avec le contexte Flask local. Les exécuter uniquement sur l'instance de confiance.

```powershell
python scripts/visuals.py --install
docker exec supply-chain-airflow airflow dags unpause sc_observability
Get-Content -Raw -Encoding UTF8 dashboards/check_superset.py | docker exec -i supply-chain-superset python -
python scripts/export_bi.py
python scripts/catalog.py
```

Le provisioning Grafana charge config/grafana et dashboards/grafana. Le script scripts/monitoring.py les régénère et prépare le lecteur dédié. Redémarrer Grafana après modification des sources ou des alertes. Les règles couvrent la publication au-delà de 45 minutes, un échec GX publié, un pic sur la dernière fenêtre de création, un retard de télémétrie et un échec MLflow. Les alertes de fraîcheur sont attendues en consultation statique. Aucun envoi externe n'est configuré.

## Validation

```powershell
python -m unittest discover -s tests/unit -v
python scripts/integration.py --olist 265 --fixtures 12 --wait
python scripts/check_centers.py
python scripts/verify.py
Get-Content -Raw -Encoding UTF8 dashboards/check_superset.py | docker exec -i supply-chain-superset python -
```

Les douze messages de test historiques déclenchent la quarantaine. Utiliser --fixtures 0 sur un topic vierge et adapter --olist au nombre de messages uniques rejoués. Les tests d'intégration sont des scripts Spark autonomes. Le lanceur attend les DAG actifs et écrit dans logs/integration. Il suppose Airflow standalone avec SQLite et un flux Olist sans répétitions volontaires. Les tests JDBC et Delta écrivent dans des emplacements de test. Le script verify requiert PostgreSQL, MLflow et Grafana en service.

La campagne à 255 événements et 12 rejets a validé les quinze scripts d’intégration. Au dernier contrôle, les cinq tests unitaires, les requêtes des 122 graphiques Superset et des 80 panneaux Grafana ont réussi. Le DAG complet du 26 décembre totalise 23 tâches réussies.

## Gouvernance et perspectives

Garder les identifiants dans `.env`, les données détaillées hors Git et les volumes sur un poste isolé. Les lecteurs PostgreSQL dédiés réduisent les droits des tableaux. Les données pseudonymisées restent recoupables. La [procédure de reprise](docs/architecture/architecture.md) décrit les checkpoints et les limites de conservation.

Le rejeu historique et le traitement périodique sur une seule machine limitent les conclusions sur la latence. Avant production, tester la restauration, isoler le socket Docker, sécuriser Kafka et MLflow, mesurer la charge et réévaluer les modèles sur plusieurs périodes complètes. Les responsabilités individuelles des trois contributeurs sont proposées dans la [fiche à valider](deliverables/04_contributions/fiche_contributions_collective.pdf).
