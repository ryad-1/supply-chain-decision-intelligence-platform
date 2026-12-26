# État au 26 décembre 2026

## Dernière livraison · visualisation

Huit dashboards Superset publiés et sept Grafana. [Atlas détaillé](docs/report/atlas.md) et [mode d'emploi](docs/report/visualisation.md). La sauvegarde locale avant refonte conserve aussi le brouillon Executive Overview. Les sept UUID des dashboards d'origine et les trente UUID de graphiques ont été retrouvés après redéploiement.

La base Airflow confirme 23 tâches réussies pour validation_20261226 et 22 pour le run du 21 décembre. Voir les [livrables de remise](deliverables/LIVRABLES.md).

- 122 graphiques Superset dont 92 ajouts. Tests API sur les huit vues, filtre SP dans Edge à 41 746 commandes et 5 202 955,05 BRL. Survol BR-SP vérifié sur carte à 27 zones. Filtrage croisé HIGH à 15 recommandations sur 27.
- 80 panneaux Grafana dont 68 ajouts. Source scpg opérationnelle et cinq règles évaluées sans erreur. Les UID et identifiants des douze panneaux d'origine sont conservés.
- Collecteur sc_observability actif toutes les dix minutes. Deux exécutions planifiées réussies. Les observations de ressources débutent à son installation. Les huit conteneurs de ce projet ont été observés démarrés. Aucun nouveau service Docker.
- Dernier instantané vérifié à 277 messages Bronze dont 265 statuts valides et 12 rejets de test. Les chiffres de la recette précédente ci-dessous s'appliquent au run antérieur.
- Installation sur volumes vierges, réception externe des alertes, vérification exhaustive sur mobile et tests de charge restent hors validation. Les campagnes ML restent expérimentales. Aucun indicateur inventé de dérive ou de lag consommateur.

## Recette initiale avant refonte

Audit initial effectué. Neuf CSV Olist en landing, 13 tables PostgreSQL, 99 441 commandes, 53 fenêtres avant rejeu. Huit graphiques dans Executive Overview. Copie avec KPI partagé préservée. Aucun cahier des charges distinct trouvé.

Run Airflow validation_20261226 déclenché après génération des événements 226 à 255. Rapports GX sous data/quality_reports/batch/20261226T200049734580Z et data/quality_reports/streaming/batch_2_final.json.

## Preuves

- DAG complet réussi, 22 tâches sur 22. Les quatre tests Spark du DAG contrôlent les faits, les cubes, les vendeurs et trajets puis la partie décisionnelle. La transaction a publié 66 754 lignes dans 14 tables, dont 13 Gold et un agrégat technique Silver. Dix bilans de qualité sont mis à jour dans la même transaction. Staging vide après commit.
- 1 550 922 lignes batch Bronze, 261 831 doublons géographiques retirés et 1 289 091 lignes Silver. Neuf résultats finaux GX positifs. SQL confirme 99 441 commandes, 96 478 livrées et 6 534 retards sur 96 470 évaluables.
- NiFi et Kafka vérifiés. Les 30 approbations générées passent dans Kafka à 19 h 58 UTC. Les offsets cumulés passent de 237 à 267 et restent à 267 après redémarrage de NiFi. Bronze contient 267 messages, Silver 255 événements uniques et la quarantaine les 12 tests antérieurs. Les 153 créations donnent 53 fenêtres et 2 pics.
- Six dashboards et 30 requêtes Superset contrôlés via API après publication. SP donne 41 746 commandes dans les deux systèmes. Le graphique mensuel totalise 99 441 commandes. Exports vérifiés, copie historique conservée.
- Deux dashboards, douze panneaux Grafana, trois règles évaluées sans erreur après publication. [Flux](docs/report/sc-stream.png) et [qualité](docs/report/sc-health.png) contrôlés dans Edge. La fraîcheur est revenue à la normale après le commit. Aucun canal externe configuré.
- Les trois runs MLflow sont terminés et leurs identifiants concordent avec PostgreSQL. [Évaluation et baselines](docs/report/modeles.md). Classification non exploitable en production, régression à améliorer et demande saisonnière retenue sur validation.
- Cinq tests unitaires et quinze [scripts d'intégration](docs/report/validation.md) réussis. scripts/verify.py contrôle les agrégats, les lecteurs, les runs et Grafana. Les exports NiFi ont été vérifiés sans correspondance avec les secrets locaux. Le montage Spark renforcé a été appliqué. Données brutes, code, tests et configuration en lecture seule, .env absent du montage.

## Reprise

Incident Airflow du 26 décembre 2026 corrigé en cours de cycle. Un ancien airflow-webserver.pid désignait le PID 32 réutilisé par un autre processus. Le serveur web a redémarré avec un PID distinct et le fichier obsolète a été déplacé hors du volume. La page de connexion répond en HTTP 200 et /health indique que la base, le scheduler et le triggerer sont sains. Compose valide la nouvelle commande de démarrage et le contrôle HTTP. Ils seront appliqués lors du prochain docker compose --profile orchestration up -d airflow, hors cycle actif.

Le DAG rapide supply_chain_speed est actif toutes les 15 minutes. Premier cycle planifié scheduled__2026-12-26T20:15:00+00:00 terminé avec succès à 20 h 46 UTC, sept tâches réussies. La comparaison de scripts/signature.py avec logs/before-speed.txt donne 15 tables identiques hors métadonnées techniques. La réconciliation reste en version 5. Le cycle suivant a démarré automatiquement.

NiFi avait été arrêté après le premier transfert. Il est de nouveau actif lors de la refonte. Mettre le DAG rapide en pause et attendre la fin du cycle actif avant tout recalcul complet.

## Limites à traiter avant production

- Qualification ML sur des fenêtres complètes et surveillance de dérive. Les données s'arrêtent en 2018.
- Restauration complète sur machine vierge et essais de charge. La refonte a ajouté la recette visuelle Edge aux tests API.
- Rôle d'écriture dédié, restriction du socket Docker, transport chiffré, validation des durées de conservation et canal d'alerte externe à définir. Les alertes locales sont évaluées par Grafana.
- Les messages Kafka historiques ont expiré sauf les trente derniers. Préserver les checkpoints et Bronze. La procédure de reprise est décrite dans [l'architecture](docs/architecture/architecture.md).
