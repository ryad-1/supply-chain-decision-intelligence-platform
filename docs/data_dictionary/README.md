# Dictionnaire métier

Le [catalogue physique](catalogue.md) inventorie les champs Delta et SQL. Le script `python scripts/catalog.py` le régénère sur l'instance courante. Les contrats de types et clés se trouvent dans config/spark/silver_schemas.json et les contrôles dans config/quality. Les dates Spark utilisent UTC. Les montants sont en réaux brésiliens (BRL).

## Entrées Olist

Source | Grain et clé | Usage
---|---|---
customers | customer_id | client de la commande, customer_unique_id relie plusieurs commandes
orders | order_id | achat, approbation, expédition, livraison et échéance
order_items | order_id, order_item_id | article, produit, vendeur, prix et fret
order_payments | order_id, payment_sequential | fraction de paiement
order_reviews | review_id, order_id | avis et note sur cinq
products | product_id | catégorie et attributs physiques
sellers | seller_id | ville, État et préfixe postal
product_category_translation | product_category_name | libellé anglais
geolocation | observation sans clé unique | observations géographiques, coordonnées médianes approximatives par préfixe
orders.events | topic, partition, offset en Bronze puis event_id en Silver | statut créé, approuvé, expédié ou livré

Un événement est identifié par order_id suivi du type, séparés par un souligné. event_time désigne la date métier Olist. timestamp est la réception Kafka. _silver_timestamp trace le traitement et _published_at la publication. L'horloge historique n'est pas un indicateur de fraîcheur technique.

## Contrats Gold et PostgreSQL

Objet | Grain | Calcul ou précaution
---|---|---
fact_orders | commande | agréger paiements, avis et articles avant jointure
fact_order_items | ligne de commande | prix et fret de cette ligne uniquement
dim_date, dim_customer, dim_product, dim_seller, dim_geolocation | jour, client, produit, vendeur, préfixe | dimensions Delta
orders_events_unified | événement | provenance batch et flux, une seule occurrence par event_id
analytics.logistics_kpis | une ligne | delivered_orders / total_orders, late_orders / evaluable_deliveries
analytics.cube_logistics | année, mois, État et sous-totaux | niveau 0 détaillé, 6 par État, 7 global
analytics.cube_sales | année, mois, État, catégorie et sous-totaux | niveau 0 détaillé, 15 global, effectifs distincts non additifs
analytics.daily_demand | jour civil | toutes les commandes, jours sans achat inclus
analytics.regional_performance | État, ville | distinguer les homonymes par État
analytics.seller_scores | vendeur | indicateurs calculés sur les couples commande et vendeur, score nul si inéligible
order_routes | commande, vendeur | distance orthodromique entre centroïdes postaux par Haversine
analytics.route_performance | État vendeur, État client | pondérer les distances par known_distances, une commande peut emprunter plusieurs trajets
delivery_features | commande évaluable | cibles réservées à l'entraînement et à l'évaluation
predictions.delay_predictions | commande de test | probabilité, seuil choisi en validation, classe réelle et prédite
predictions.delivery_predictions | commande de test | jours réels, prédits, erreur absolue
predictions.demand_forecasts | jour cible | horizon 1 à 7, méthode, date d'origine et run
monitoring.stream_metrics | heure active de création | z_score selon les heures actives antérieures
intelligence.detected_anomalies | fenêtre atypique | sous-ensemble des métriques
intelligence.recommendations | règle et entité | priorité, motif, valeur, action à examiner
monitoring.event_flow | minute Kafka, type | effectif Silver, dernière date métier
monitoring.quality | jeu de données | bilan et résultat GX du dernier état publié

Un retard signifie que la date civile de livraison dépasse la date promise. delivery_days mesure les secondes entre achat et livraison divisées par 86 400. Les commandes sans évaluation ne sont pas assimilées à des livraisons ponctuelles. total_product_value exclut le fret. total_payment_value provient des paiements. Éviter de sommer les commandes des vendeurs ou de moyenner des pourcentages préagrégés.

```sql
SELECT customer_state, SUM(total_orders) AS orders,
       ROUND(100.0 * SUM(late_orders) / NULLIF(SUM(evaluable_deliveries),0), 2) AS late_pct
FROM analytics.cube_logistics
WHERE grouping_level = 6
GROUP BY customer_state
ORDER BY orders DESC;
```

## Décisions

Les poids du score vendeur sont 40 % ponctualité, 20 % livraison, 20 % satisfaction et 20 % préparation. Les seuils d'éligibilité sont 10 commandes, 5 livraisons évaluables, 5 avis et 5 observations de préparation. Les classes changent à 50, 70 et 85 points.

Les pics nécessitent cinq fenêtres antérieures, cinq créations et un score normalisé d'au moins trois. La référence utilise au plus vingt fenêtres non vides et un écart-type minimal de un. Le calcul relit le flux validé, une limite de passage à l'échelle. Les règles ciblent vendeurs à risque, régions à 10 % de retard et trajets à 12 % avec 100 observations minimum, pics et hausse prévue de 20 %. Les seuils vivent dans config/business_rules. Une recommandation reste à examiner. La régénération remplace les statuts et ne constitue pas un historique d'actions.
