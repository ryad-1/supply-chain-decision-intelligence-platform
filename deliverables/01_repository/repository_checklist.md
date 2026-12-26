# Contrôle de remise du 26 décembre 2026

| Élément | Vérification |
|---|---|
| Périmètre | Mission jointe, README, PROJECT_STATUS, architecture, dictionnaire, rapports de recette, code et configurations. Aucun cahier des charges distinct retrouvé dans le dépôt. |
| Exécution | Configuration Compose valide avec les six profils. Dockerfiles Spark, Airflow et Superset présents. Huit services du projet observés actifs. |
| Données | Neuf fichiers dans data/raw sur le poste. Procédure [Kaggle et installation](installation_guide.md). Données exclues de la remise. |
| Initialisation | .env.example sans valeur secrète, bootstrap.py, schémas Silver, groupes NiFi et définition des sorties disponibles. |
| Traitements | Rejeu, batch, streaming, contrôles GX, quarantaine, deux faits, deux cubes, modèles et publication JDBC présents. |
| Tests exécutés lors de la remise | 5 tests unitaires, verify.py, check_centers.py et check_superset.py réussis. PostgreSQL, expériences MLflow et vues interrogés. |
| Preuves antérieures | [15 scripts Spark sur 15](../../docs/report/validation.md) au stade de 255 événements valides et 12 rejets. Airflow confirme les 23 succès de validation_20261226. |
| BI | [Export Superset](../../dashboards/supply-chain.zip) et [provisioning Grafana](../../dashboards/grafana-provisioning.zip) ouverts en lecture. Les requêtes de 122 graphiques et de 80 panneaux ont réussi. |
| Git | Exclusions vérifiées avec git check-ignore. Contrôle des différences avec git diff --check. Les scripts et configurations destinés aux conteneurs utilisent des fins de ligne LF. |
| Confidentialité | Recherche des valeurs secrètes du .env local, clés privées et jetons usuels dans les fichiers candidats et archives. Relecture des captures retenues. Ce contrôle ne constitue pas un audit de sécurité exhaustif. |
| Hors validation | Installation sur volumes vierges, restauration après sinistre, haut débit, alertes externes, conformité réglementaire et déploiement distribué. |

## Reproduire les contrôles

Les tests d’intégration écrivent dans des emplacements dédiés. Adapter les effectifs selon le [guide](installation_guide.md). Pour les vérifications légères sur une instance publiée, utiliser les commandes suivantes à la racine.

```powershell
docker compose --profile '*' config -q
python -B -m unittest discover -s tests/unit
python -B -X utf8 scripts/verify.py
python -B -X utf8 scripts/check_centers.py
Get-Content -Raw -Encoding UTF8 dashboards/check_superset.py | docker exec -i supply-chain-superset python -
git check-ignore .env data/raw/olist_orders_dataset.csv logs/integration
git diff --check
git status --short
```

Le dépôt exclut les dossiers de calcul, volumes locaux de données, journaux, anciennes sauvegardes et outils temporaires. L’archive de remise contient les fichiers candidats du répertoire de travail sans métadonnées Git. Relire les changements avant publication publique, notamment après toute nouvelle capture.
