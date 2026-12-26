# Architecture, exploitation et traçabilité

```mermaid
flowchart LR
    O[9 CSV Olist] --> N[NiFi batch] --> L[Landing batch] --> B[Delta Bronze]
    O --> R[Rejeu Python] --> J[JSON atomiques] --> S[NiFi streaming]
    S --> K[Kafka orders.events] --> BS[Delta Bronze Kafka]
    B --> Q[Spark + GX]
    BS --> QS[Spark Structured Streaming + GX]
    Q --> V[Silver batch]
    QS --> VS[Silver événements]
    Q --> X[Quarantaine]
    QS --> X
    V --> F[Dimensions et faits Gold]
    V --> U[Gold événements unifiés]
    VS --> U
    VS --> A[Anomalies par heure]
    F --> C[Spark SQL et cubes]
    F --> G[Vendeurs et trajets]
    F --> M[MLlib]
    C --> M
    M --> T[MLflow]
    G --> D[Recommandations]
    M --> D
    A --> D
    C --> P[PostgreSQL]
    M --> P
    G --> P
    D --> P
    A --> P
    VS --> P
    P --> H[Superset]
    P --> W[Grafana]
```

## Contrats de traitement

- Le producteur ordonne les événements sur la date métier, le statut puis la commande. Un fichier temporaire devient JSON par renommage. NiFi conserve son état ListFile. Le groupe batch copie les CSV avec refus d'écrasement. Le groupe streaming vérifie les attributs, transmet la clé order_id et les en-têtes de provenance. Kafka conserve trois partitions, une réplique et une rétention configurée de 168 h.
- Bronze batch ajoute un fichier seulement si son empreinte SHA-256 est nouvelle pour cette table. Un nouveau contenu sous le même nom constitue une nouvelle version. Examiner les conflits de clés avant tout remplacement de source. Bronze streaming démarre à earliest en l'absence de checkpoint et échoue sur perte d'offset.
- Silver batch convertit les types selon config/spark/silver_schemas.json, élimine les doublons métier exacts, repère les clés contradictoires puis applique GX et les contrôles ligne à ligne. Un échec GX final interrompt le traitement. Les rapports sont dans data/quality_reports.
- Silver flux vérifie version 1, source, statut, champs et horodatages. Le MERGE utilise event_id côté valide, topic, partition et offset côté rejet. La réconciliation construit les mêmes identifiants depuis les dates batch. Les drapeaux seen_in_batch et seen_in_stream permettent de suivre le recouvrement. Les conflits vont dans quarantine/reconciliation/event_conflicts.
- Les faits et les cubes restent calculés sur le batch. Le flux met à jour les événements unifiés, les pics, les recommandations et le suivi. Une commande exclusivement streaming rejoint les KPI financiers au prochain batch contenant ses articles. Aucun montant n'est ajouté depuis un événement de statut.
- Les 13 sorties de config/serving/gold_tables.json passent par staging JDBC avec comptage source et destination. Le flux par minute provient directement de Silver. Une transaction conserve les objets SQL et leurs droits, valide les volumes et actualise monitoring.quality. Une erreur provoque un rollback. Les écritures Delta de tables différentes restent indépendantes.

## Ordonnancement

```mermaid
flowchart TD
    P[Précontrôles] --> B[Bronze → Silver → Gold batch]
    P --> S[Bronze → Silver → anomalies]
    B --> R[Réconciliation]
    S --> R
    R --> C[Cubes]
    C --> M[Variables → retard → durée → demande]
    C --> G[Scoring → géographie]
    M --> D[Recommandations]
    G --> D
    D --> T[Tests faits, cubes, analyses et décisions]
    T --> J[Publication transactionnelle]
```

Les branches représentent les dépendances. SequentialExecutor exécute une tâche à la fois. Le verrou flock dans Spark protège chaque soumission, y compris après une interruption du client Docker. Une commande spark-submit directe doit prendre le même verrou. La branche périodique vérifie au démarrage qu'aucun DAG complet ne tourne. Mettre le DAG rapide en pause et attendre la fin du cycle actif avant un recalcul intégral. Le verrou par tâche ne garantit pas une isolation de deux cycles entiers.

## Reprise et confidentialité

1. Suspendre les déclenchements. Relever le run Airflow, la tâche et les journaux. Vérifier le dernier commit Delta, le dernier rapport GX et la date PostgreSQL. Si une publication échoue, contrôler le schéma puis reprendre la tâche. Les tables temporaires sont remplacées au prochain essai.
2. Conserver ensemble data, models, les checkpoints et les volumes NiFi, Kafka, Ivy, Airflow, MLflow, PostgreSQL, Superset et Grafana. Sauvegarder les bases avec pg_dump et les rôles séparément, protéger les sauvegardes et tester la restauration sur une autre instance. Ne jamais utiliser down -v. La persistance locale ne remplace pas une sauvegarde hors machine.
3. Relancer les consommateurs avec leurs checkpoints. Si Kafka a expiré, reconstruire dans des chemins isolés depuis Bronze et les fichiers bruts, avec de nouveaux checkpoints et comparaison des clés avant bascule. Rejouer le même fichier JSON intact ne force pas ListFile à le renvoyer. Ne pas effacer son état.
4. Les identifiants, codes postaux, dates et avis restent potentiellement identifiants par recoupement. Limiter l'accès aux données détaillées, exclure les textes d'avis des dashboards et filtrer les journaux de démonstration. Documenter finalité, responsable, base de traitement, durées justifiées par couche, demandes d'accès et suppression, y compris versions Delta et sauvegardes. Ces mesures ne valent pas certification RGPD.
5. PostgreSQL réserve les écritures au pipeline. Le compte historique du pipeline est superutilisateur, à séparer d'un rôle de migration avant déploiement. Superset utilise superset_reader, Grafana sc_monitor. Ne jamais publier .env ni les sorties de docker inspect contenant des variables. La clé Superset doit rester stable. Le socket Docker donne à Airflow un contrôle étendu sur l'hôte. DAG et scripts BI réservés aux administrateurs de confiance. Kafka PLAINTEXT et MLflow local sans authentification exigent un réseau isolé.
