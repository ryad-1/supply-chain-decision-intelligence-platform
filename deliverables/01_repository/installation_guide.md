# Installation et reprise

Pour une instance existante, conserver les volumes et suivre [la reprise](../../README.md#reprendre-linstance-existante). Les étapes suivantes visent un poste neuf.

## Préparer le poste

Utiliser Docker Desktop en mode Linux avec WSL2 et Compose v2, PowerShell, Git et Python 3.12. La validation locale a utilisé environ 8 Go de mémoire Docker. Prévoir une marge pour le système, les images, les CSV et les versions Delta.

À la racine du dépôt, préparer les outils de contrôle et la configuration.

```powershell
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
.venv\Scripts\Activate.ps1
python scripts/bootstrap.py env
docker compose --profile '*' config -q
```

Le script reprend [.env.example](../../.env.example) et génère les secrets pour les champs vides. Il refuse de remplacer un fichier existant. Garder les noms standard de bases et de comptes. Conserver les secrets PostgreSQL, NiFi, Superset et Grafana hors du dépôt. Un changement dans .env ne réinitialise pas un compte déjà créé dans un volume.

## Télécharger les données Olist

1. Ouvrir la [fiche Olist sur Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), se connecter si nécessaire, consulter les conditions d’utilisation, télécharger l’archive publique et conserver l’attribution à Olist.
2. Extraire les fichiers directement sous `data/raw/`. Les huit fichiers de la forme `olist_<entité>_dataset.csv` correspondent à customers, geolocation, orders, order_items, order_payments, order_reviews, products et sellers. Le neuvième se nomme `product_category_name_translation.csv`. Conserver les noms et contenus originaux.
3. Vérifier les neuf fichiers et les 99 441 commandes de la version étudiée. Adapter les tests de volume si la version change.

```powershell
Get-ChildItem data/raw -Filter *.csv | Select-Object Name,Length
(Import-Csv data/raw/olist_orders_dataset.csv | Measure-Object).Count
```

## Démarrer dans le bon ordre

1. Suivre [Première installation](../../README.md#première-installation-sur-une-machine-vide) à partir de la construction des images si .env vient d’être créé. Initialiser PostgreSQL une seule fois.
2. Créer le topic à trois partitions et importer les deux groupes [NiFi](../../config/nifi/). Activer le service Kafka et les processeurs. Confirmer les fichiers dans data/landing/batch et les messages dans le topic.
3. Démarrer Spark, MLflow et Airflow selon [Reprendre l’instance](../../README.md#reprendre-linstance-existante). Suspendre le cycle rapide pendant le calcul manuel. Attendre le succès de la publication avant de charger les vues.
4. Terminer la configuration de Superset puis Grafana en suivant le README. Sur une installation neuve, les identifiants numériques des dashboards peuvent changer. Les retrouver par leur titre.
5. Appliquer [les contrôles](../../README.md#validation) avec les compteurs du poste. Pour 265 événements sans messages de test, utiliser `python scripts/integration.py --olist 265 --fixtures 0 --wait`.

## Vérifier les interfaces

```powershell
docker compose --profile '*' ps -a
Invoke-RestMethod http://localhost:3011/api/health
Invoke-RestMethod http://localhost:8080/health
```

Ouvrir [Grafana sur 3011](http://localhost:3011/) et [Airflow sur 8080](http://localhost:8080/). Le compte admin Airflow standalone est associé au fichier privé /opt/airflow/standalone_admin_password.txt du conteneur. Pour Grafana, utiliser le secret du premier démarrage. Garder les journaux bruts privés. La [procédure de reprise](../../docs/architecture/architecture.md) couvre les checkpoints et sauvegardes.
