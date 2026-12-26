# Évaluation MLflow du 26 décembre 2026

Les trois exécutions ont le statut FINISHED. Les versions du registre restent expérimentales.

## Livraison

Les deux forêts aléatoires Spark MLlib utilisent 40 arbres et une profondeur maximale de 6. Le classifieur pondère les classes. Le jeu de test contient 14 557 commandes. Les achats sont découpés par quantiles chronologiques approximatifs à 70 et 85 %. Une commande d'entraînement ou de validation doit avoir été livrée avant la coupure suivante. Les indexeurs et l'encodage sont ajustés sur l'entraînement. Le seuil du classifieur maximise le F1 en validation.

Les dix entrées décrivent le panier, le fret, le nombre de vendeurs, le délai promis, le calendrier et l'État client. Les dates réelles et les cibles restent disponibles pour filtrer et évaluer. Elles sont absentes de l'assembleur. Cette revue écarte les fuites directes identifiées. Elle ne démontre pas que chaque valeur historique était disponible à l'instant de commande. L'échantillon livré et évaluable introduit un biais de sélection.

Mesure | Modèle | Référence
---|---:|---:
Exactitude retard | 81,20 % | 95,74 % en prédisant toujours ponctuel
Précision retard | 4,75 % | prévalence 4,26 %
Rappel retard | 17,90 % | 0 %
F1 retard | 0,0750 | 0
Aire ROC | 0,4773 | 0,5 aléatoire
Aire précision-rappel | 0,0423 | prévalence 0,0426
MAE durée | 4,47 j | moyenne train 6,38 j, promesse 10,76 j
RMSE durée | 5,76 j | moyenne train 7,40 j
R² durée | −0,113 | moyenne train −0,838

Le seuil 0,5 donne 111 vrais positifs, 2 228 faux positifs, 509 faux négatifs et 11 709 vrais négatifs. La classification ne doit pas déclencher d'action automatique. La régression améliore les références opérationnelles mais son R² négatif limite sa portée. Tester des historiques vendeurs décalés, la distance connue à l'achat et des fenêtres glissantes avant tout déploiement. Ne pas réutiliser le test pour choisir les hyperparamètres.

- Classification `9d14a8d226374889a29a152fca5fd5a7`
- Régression `0efb071f8136463d91bb91d64886a671`

## Demande

Run `19a0ad328fb2470db7dc0d2d8b0b89be`. La forêt de 40 arbres, profondeur 5, utilise les décalages 1, 7 et 14 jours, les moyennes des 7 et 14 jours précédents, le mois et le jour de semaine. Chaque horizon récursif utilise les prédictions antérieures. Le jour terminal potentiellement incomplet est exclu. La sélection utilise désormais une semaine de validation distincte du test. La référence reprend la semaine précédente.

MAE en commandes par jour | Forêt | Référence saisonnière
---|---:|---:
Origine 15 juillet 2018 | 98,57 | 96,71
Origine 12 août 2018 | 33,14 | 30,14
Validation du 3 au 9 octobre | 4,43 | 0,29
Test du 10 au 16 octobre | 0,14 | 0,29

La méthode publiée est seasonal_naive. La forêt réentraînée est conservée comme candidate dans MLflow. Les 6 512 commandes d'août tombent à 16 en septembre et 4 en octobre. La faible erreur en octobre ne valide pas la capacité de prévision en activité normale. Les deux origines estivales constituent des diagnostics complémentaires, insuffisants pour généraliser. Exiger un historique complet et une évaluation multi-origines avant production.
