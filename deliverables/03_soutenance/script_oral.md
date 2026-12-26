# Script de soutenance

## 01 — Supply Chain Decision Intelligence Platform

**Ryad Ghazaouni**

Bonjour à toutes et à tous. Avec Aya Khalil et Malak Lotfi, nous avons étudié la promesse de livraison sur les données brésiliennes d’Olist. Nous allons suivre une commande depuis son arrivée dans le système jusqu’à la décision qu’un responsable logistique peut prendre. Notre fil conducteur sera une question simple. Quand une commande arrive en retard, de quelles preuves disposons-nous pour décider où intervenir ? Commençons par mesurer l’ampleur du problème.

## 02 — 6 534 livraisons ont dépassé la date promise

**Ryad Ghazaouni**

Nous comptons 96 478 commandes au statut livré. Pour huit d’entre elles, les informations ne permettent pas de trancher sur le retard. Parmi les 96 470 restantes, 6 534 arrivent après le jour annoncé. Cela représente 6,77 %. Une moyenne nationale seule ne nous dit pas s’il faut revoir la préparation, le transport ou la promesse commerciale. Nous avons donc organisé le projet autour de six questions.

## 03 — Six usages pour la revue logistique

**Ryad Ghazaouni**

Le responsable suit d’abord les délais et évalue les vendeurs. Il compare ensuite les destinations et vérifie les variations inhabituelles du volume. Les règles proposent des dossiers à examiner. Enfin, les modèles tentent d’anticiper la charge et le risque. Dans chaque cas, nous devons pouvoir retrouver la population de départ. C’est ce qui nous a amenés à étudier précisément les relations entre les fichiers.

## 04 — Neuf fichiers décrivent 99 441 commandes

**Ryad Ghazaouni**

Olist fournit un historique de 2016 à 2018. Le nombre d’articles dépasse celui des commandes et plusieurs paiements peuvent régler un seul panier. Imaginons deux articles réglés en deux fois. Une jointure brute donne quatre lignes et double la valeur du panier. Nous agrégeons donc chaque mesure au bon niveau avant de la rapprocher des autres. Voyons maintenant où cette opération intervient dans la plateforme.

## 05 — Architecture de la plateforme

**Ryad Ghazaouni**

NiFi achemine les fichiers et les événements. Kafka conserve les messages jusqu’à leur consommation ou leur expiration. Spark traite les données dans Delta Lake et contrôle leur qualité. PostgreSQL sert les indicateurs à Superset et à Grafana. Airflow pilote les calculs et MLflow garde les expériences. Les flèches indiquent les dépendances logiques. Sur notre poste, les calculs Spark se succèdent. Je passe la parole à Aya pour expliquer comment les deux voies se rejoignent.

## 06 — Deux voies partagent la même clé d’événement

**Aya Khalil**

Merci Ryad. Un statut d’approbation peut être reconstruit depuis le fichier historique et reçu par Kafka. Nous calculons un identifiant commun et conservons les deux provenances. Les statuts alimentent la supervision, tandis que les prix proviennent des articles du batch. À chaque étape, Bronze garde le brut, Silver contrôle les valeurs et Gold les regroupe pour l’analyse. Observons maintenant le trajet réel d’un message.

## 07 — Le rejeu préserve la trace de chaque message

**Aya Khalil**

À gauche, le groupe NiFi extrait les attributs du JSON et dirige les erreurs vers une branche dédiée. À droite, nous lisons les bornes Kafka. En soustrayant les premières positions des bornes finales exclusives, nous obtenons treize, dix-neuf et huit messages. Le total disponible est quarante. Spark a déjà conservé 277 positions en Delta. Cette différence s’explique par la rétention. Il reste à distinguer les messages valides des rejets.

## 08 — Douze contrôles réussis sur le micro-lot 3

**Aya Khalil**

Cette capture provient du rapport Great Expectations. Les contrôles vérifient notamment les clés et le schéma. Sur le cumul, douze messages de test ont rejoint la quarantaine. En batch, nous retirons 261 831 doublons géographiques exacts. Les faits commandes et articles alimentent deux cubes. Avant la publication des treize sorties Gold, nous comparons les effectifs en transit. La transaction SQL protège ensuite la lecture des tableaux. Voyons ce qu’ils révèlent.

## 09 — Quinze dossiers sont hautement prioritaires

**Aya Khalil**

Parmi les 3 095 vendeurs, 1 270 disposent de suffisamment d’observations. La ponctualité représente quarante pour cent du score. Trois vendeurs obtiennent moins de cinquante points. Dix régions dépassent ou atteignent le seuil de dix pour cent de retards et deux pics franchissent le seuil statistique. Ces quinze dossiers sont prioritaires. Douze trajets complètent la file. Chaque dossier attend une revue humaine. Pourrait-on aussi anticiper les difficultés ?

## 10 — Trois prévisions à deux moments distincts

**Aya Khalil**

À l’achat, nous cherchons à prévoir le retard et le délai avec dix variables disponibles ou supposées disponibles à cet instant. Nous excluons les dates de réception de l’assemblage. Les coupures suivent l’ordre des achats et les cibles doivent être connues à temps. À la clôture de chaque jour, une autre tâche prévoit la semaine suivante. MLflow conserve les paramètres et les versions. Malak va maintenant comparer les résultats aux règles simples.

## 11 — Les prévisions restent expérimentales

**Malak Lotfi**

Merci Aya. Le classifieur détecte 111 retards et produit 2 228 fausses alertes. Prédire toujours ponctuel donne même une meilleure exactitude. Pour la durée, l’erreur absolue moyenne descend de 6,38 à 4,47 jours, mais le R² reste négatif. Pour la demande, la référence saisonnière gagne en validation. Le test d’octobre favorise la forêt, sur une période presque vide. Ces limites nous conduisent à privilégier les faits observés pour la revue métier.

## 12 — Superset permet de vérifier le périmètre

**Malak Lotfi**

Dans le Business Decision Center, nous partons des 99 441 commandes. La valeur des produits exclut le fret. En sélectionnant São Paulo comme destination, nous retrouvons 41 746 commandes et un peu plus de 5,2 millions de réaux. Nous pouvons ensuite consulter les retards par trajet et revenir aux priorités hautes. Avant de commenter ces chiffres, il faut vérifier la date de leur dernière publication.

## 13 — La supervision distingue les dates de traitement

**Malak Lotfi**

Grafana affiche les positions Kafka lues et les événements valides. Airflow confirme le succès des 23 tâches de l’exécution du 26 décembre. Le cycle rapide est prévu toutes les quinze minutes et la collecte de supervision toutes les dix minutes. Une tâche longue peut retarder ces deux cycles. Le registre MLflow permet de retrouver les versions utilisées. Nous avons donc des preuves de fonctionnement. Précisons ce qu’elles couvrent.

## 14 — Quels contrôles avons-nous réalisés ?

**Malak Lotfi**

Cinq tests unitaires et quinze scripts d’intégration ont réussi. La campagne d’intégration portait sur 255 événements valides. Dix autres ont été rejoués ensuite. Nous distinguons ces états pour que les résultats soient vérifiables. Les comptes de lecture sont séparés et les identifiants restent pseudonymes. Le croisement de dates et de zones postales demeure possible. Une exploitation réelle demanderait une politique de conservation et des tests de restauration. Nous pouvons maintenant conclure.

## 15 — Quelles décisions prendre aujourd’hui ?

**Malak Lotfi**

Le responsable peut comparer des retards sur une population définie et retrouver la règle qui a ouvert chacun des 27 dossiers. Nous commencerions par examiner les quinze priorités hautes. Pour aller plus loin, nous voulons intégrer de vrais événements transporteurs, valider les modèles sur plusieurs périodes et mesurer les suites données aux recommandations. C’est cette dernière mesure qui permettra d’évaluer le bénéfice pour l’équipe logistique. Merci pour votre attention. Nous sommes prêts à répondre à vos questions.
