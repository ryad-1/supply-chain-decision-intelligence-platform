# Provenance des 75 captures

Les captures d’interfaces ont été réalisées avec Edge et un profil de démonstration isolé. Les compteurs se rapportent à décembre 2026. Les achats Olist datent de 2016 à 2018.

| Dossier | Lecture |
|---|---|
| [NiFi](nifi/) | Les deux groupes d’ingestion. Recadrage de la barre de compte. Les compteurs à cinq minutes peuvent être à zéro entre deux rejeux. |
| [Kafka](kafka/offsets.png) | Sortie réelle des outils kafka-topics et kafka-get-offsets dans le conteneur. Les bornes de fin sont exclusives. |
| [Spark et Delta](spark/) | Inventaire réel des répertoires _delta_log et nombre de fichiers JSON. gx.png présente les statistiques et attentes du rapport batch_3_final.json. |
| [Airflow](airflow/) | Grilles de l’exécution complète et du cycle rapide. Groupes de tâches repliés. |
| [MLflow](mlflow/) | Registre, expériences, exécutions et mesures. Préfixes 9d14 pour le retard, 0efb pour la durée et 19a0 pour la demande. |
| [Superset](superset/) | 42 vues. Les numéros 1, 3, 4, 5, 6, 7, 8 et 9 correspondent respectivement à la synthèse, à la logistique, aux vendeurs, à la géographie, aux prédictions, aux recommandations, au centre de décision et aux performances ML. |
| [Grafana](grafana/) | 16 vues. Les préfixes sc-stream, sc-health, sc-anomaly, sc-mlops, sc-live, sc-pipeline et sc-infra désignent les sept tableaux. |

Pour Kafka, Delta et GX, Edge affiche les sorties texte extraites des commandes, des dossiers et du JSON locaux. Ces trois vues ne sont pas des consoles graphiques natives. Les captures Superset et Grafana proviennent de la campagne de recette du dépôt. Les suffixes numériques correspondent au défilement vertical. Pour le détail des graphiques, consulter [l’atlas](../../docs/report/atlas.md).
