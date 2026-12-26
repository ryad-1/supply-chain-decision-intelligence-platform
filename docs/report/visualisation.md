# Mise en service et contrôles des visualisations

[Atlas des éléments, URL et captures](atlas.md) · [Superset](../../dashboards/supply-chain.zip) · [Grafana](../../dashboards/grafana-provisioning.zip)

## Démarrage sur l'instance existante

```powershell
docker compose --profile serving --profile monitoring up -d postgres superset grafana
docker compose --profile processing --profile ingestion --profile ml --profile orchestration up -d kafka spark mlflow airflow
docker exec supply-chain-airflow airflow dags list
```

NiFi est nécessaire pour transmettre de nouveaux fichiers. Démarrer avec `docker compose --profile ingestion up -d nifi`. Attendre la fin d'un traitement actif avant de recréer un conteneur. Les dashboards restent consultables sur le dernier instantané avec uniquement PostgreSQL, Superset et Grafana.

## Déploiement reproductible

```powershell
python scripts/visuals.py --install
docker exec supply-chain-airflow airflow dags unpause sc_observability
docker compose --profile monitoring restart grafana
python scripts/check_centers.py
python scripts/verify.py
Get-Content -Raw -Encoding UTF8 dashboards/check_superset.py | docker exec -i supply-chain-superset python -
python scripts/export_bi.py
python scripts/visual_inventory.py
```

Les scripts supposent les noms de conteneurs du dépôt et les six dashboards d'origine. Le déploiement actualise les objets gérés par titre, fixe les UID Grafana et refuse de retirer du layout un graphique supplémentaire non géré. Avant une nouvelle intervention, sauvegarder les éventuels changements manuels. L'archive avant refonte contient la copie non publiée, les définitions de provisioning, les scripts précédents et les deux vues Grafana actives. Les archives ne contiennent pas les mots de passe des connexions.

Pour reconstruire les captures sous Windows avec Edge et les dépendances de requirements.txt, utiliser un compte local de confiance. Le script ouvre un profil temporaire indépendant, crée une session de test Superset avec le contexte de l'application ou utilise les identifiants Grafana locaux. Les tests d'interaction supposent les identifiants d'origine et un écran virtuel 1520 × 890.

```powershell
python scripts/capture.py 1 3 4 5 6 7 8 9
python scripts/capture.py 8 --filters
python scripts/capture.py 7 --priority
python scripts/capture.py sc-live sc-stream sc-health sc-anomaly sc-pipeline sc-infra sc-mlops
python scripts/visual_inventory.py
```

## Sources et temporalité

- Le batch conserve les mêmes traitements. airflow/dags/sc_snapshot.py lit les fichiers actifs des tables Delta locales simples via PyArrow dans Spark. Les journaux doivent remonter à la version zéro. Le lecteur refuse une lacune, un protocole avancé, les partitions et les vecteurs de suppression. Si le journal est purgé, utiliser une lecture native Delta avant de republier. Aucun chemin de données n'est effacé.
- Les commandes anonymisées pour la BI excluent les identifiants client et commande. Avant remplacement transactionnel, le script compare volume, somme des produits et retards aux KPI. Après un nouveau batch, la date de publication déclenche leur actualisation au relevé suivant. Les données de scoring et de recommandations restent pseudonymisées.
- config/serving/visuals.sql expose les vues de lecture. Les catégories utilisent le niveau détaillé 0 du cube ventes et totalisent 13 591 643,70 BRL. Le panier produits divise cette somme au grain commande par 99 441. Le taux de retard exclut les valeurs nulles. Les flux vendeur-client comptent des trajets. Les classements de régions et trajets retiennent au moins cent observations évaluables.
- La sélection mensuelle vise l'activité et les catégories. Les dimensions vendeur et priorité ciblent les vues correspondantes. Les listes haute priorité et vendeurs à risque ont un périmètre restreint. Un filtre incompatible avec ce sous-ensemble peut produire une liste vide.
- Le DAG rapide est planifié toutes les quinze minutes. Le DAG sc_observability est planifié toutes les dix minutes avec le même exécuteur séquentiel. Les files d'attente peuvent retarder la collecte. Les tableaux de bord Grafana interrogent les données chaque minute. Réception Kafka, traitement Silver et événement métier restent distincts. Les courbes relatives de pics décalent la dernière heure métier vers maintenant pour la visualisation. Les tables affichent les véritables dates.
- Les événements, contrôles GX et offsets proviennent des données Silver, des rapports finaux disponibles et des checkpoints Bronze validés. La latence est la différence entre Kafka et Silver. Les doublons du flux sont le solde du bilan Bronze moins Silver et quarantaine. Les séries techniques commencent à l'installation. CPU et mémoire sont des échantillons de docker stats. La RAM est rapportée à la limite de chaque service et le disque au volume vu depuis Spark. running indique un processus démarré. Seuls les services avec healthcheck ont un état de santé Docker supplémentaire.
- Les métriques MLflow des trois expériences sont rapprochées des identifiants de run publiés. Le registre contient trois versions par modèle sur le relevé. Les courbes ROC et PR représentent une enveloppe discrétisée au point de pourcentage. Les aires affichées proviennent de MLflow. Les scores de la forêt pondérée ne sont pas des probabilités calibrées. Les erreurs par horizon de la référence reproduisent le décalage hebdomadaire sur le test. Les prévisions du 17 au 23 octobre ne recouvrent qu'une observation, possiblement incomplète. Les métriques par horizon de la forêt ne sont pas enregistrées. Aucun classement individuel des commandes n'est proposé.
- Les alertes locales couvrent les publications de plus de 45 minutes et la télémétrie de plus de 30 minutes, soit trois cycles, un résultat GX publié négatif, un pic sur la dernière fenêtre et un dernier run MLflow en échec. Les seuils de jauge RAM et disque de 80 et 95 % sont des repères visuels de capacité. Un contrôle bloquant GX doit aussi être examiné dans Airflow. Pas de notification externe configurée, ni de métrique de lag consommateur indépendante. Les mêmes données historiques réutilisées sur plusieurs entraînements ne suffisent pas pour établir une dérive.

## Validation du 26 décembre 2026

Après réexécution, 122 graphiques, huit vues publiées et la copie conservée. Les 30 UUID de graphiques initiaux et les sept UUID de dashboards initiaux ont été vérifiés. Les 80 requêtes Grafana ont produit des résultats, les cinq règles ont renvoyé une santé correcte et les douze identifiants de panneaux initiaux ont été conservés. Le filtre SP dans Edge et la carte concordent avec PostgreSQL. Le clic HIGH ramène la liste de 27 à 15 décisions. Le test SQL retrouve 111 vrais positifs, une MAE de 4,472 jours et 14 557 prédictions rapprochées. Les scénarios visuels couvrent les quinze dashboards sur ordinateur et deux interactions de filtre. La restauration complète à neuf et les petits écrans restent à tester.
