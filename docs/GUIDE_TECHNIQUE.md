# Guide technique — installation et exploitation

Ce guide documente l'environnement Windows/WSL2 utilisé. Les commandes de reconstruction sont destinées à une instance vide dédiée ; elles ne sont pas à rejouer sur les données validées. Adapter les chemins, le projet GCP et les identifiants aux machines cibles. Plusieurs scripts et SQL contiennent le projet `vtc-projet-516813` en dur : rechercher cette valeur dans le dépôt avant de migrer.

## 1. Préparer les services et les environnements

Prérequis : Git, Docker Desktop avec WSL2 Ubuntu, Python 3.11 ou 3.12 pour dlt (3.11 pour dbt et Spark), Java 17 dans Ubuntu, Google Cloud CLI et projet BigQuery avec facturation et API nécessaires activées. Prévoir suffisamment de disque pour Docker, PostgreSQL, les JSONL et les fichiers temporaires Spark. Configurer un budget GCP ; une alerte de budget n'est pas un plafond de dépenses.

PowerShell, depuis la racine du dépôt :

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
py -3.11 -m venv .venv-dbt
.\.venv-dbt\Scripts\python.exe -m pip install -r dbt/requirements.txt
py -3.11 -m venv .venv-dashboard
.\.venv-dashboard\Scripts\python.exe -m pip install -r dashboard/requirements.txt
```

Créer `.env` local (exemple, choisir un mot de passe local cohérent avec Docker Compose) :

```dotenv
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=vtc_db
POSTGRES_USER=vtc_user
POSTGRES_PASSWORD=REMPLACER_PAR_MOT_DE_PASSE_LOCAL
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
SIMULATION_SEED=42
GCP_PROJECT_ID=vtc-projet-516813
BIGQUERY_LOCATION=US
BIGQUERY_DATASET=vtc_raw
DESTINATION__BIGQUERY__PROJECT_ID=vtc-projet-516813
DESTINATION__BIGQUERY__LOCATION=US
```

Adapter également le mot de passe PostgreSQL dans Compose pour une installation neuve. Une modification de variable ne change pas le mot de passe d'une base déjà initialisée. Ne jamais publier `.env`.

```powershell
docker compose up -d
docker compose ps
Test-NetConnection localhost -Port 9092
Get-Content infrastructure/init.sql -Raw | docker exec -i vtc-postgres psql -v ON_ERROR_STOP=1 -U vtc_user -d vtc_db
.\.venv\Scripts\python.exe simulator/seed_data.py
.\.venv\Scripts\python.exe kafka/create_topics.py
.\.venv\Scripts\python.exe simulator/test_connections.py
```

Exécuter l'initialisation SQL uniquement sur une instance neuve. Topics : `vtc.rides`, `vtc.gps`, `vtc.payments`, `vtc.drivers`. Ne jamais exécuter `docker compose down -v` sur l'instance de travail.

## 2. Google Cloud

```powershell
gcloud auth login
gcloud config set project vtc-projet-516813
gcloud auth application-default login
gcloud auth application-default set-quota-project vtc-projet-516813
```

Utiliser les identifiants ADC, sans clé de compte de service dans le dépôt. Autoriser les requêtes et les écritures sur les datasets dédiés ; activer BigQuery et BigQuery Storage API. Les datasets `vtc_raw`, `vtc_processed`, `vtc_analytics` sont en US. Créer ceux qui manquent via la console BigQuery ou les outils de chargement, avec la même localisation.

## 3. Historique et ingestion

Pour une installation neuve, commencer avec une petite journée de test sur un projet isolé. La génération complète validée couvre 180 jours du 8 juin au 4 décembre 2026. Pour reproduire les volumes sur une base vide, traiter par lots (par exemple 6 lots de 30 jours, fins de lot : 7 juillet, 6 août, 5 septembre, 5 octobre, 4 novembre, 4 décembre 2026), dans l'ordre chronologique. Exemple du premier lot :

```powershell
.\.venv\Scripts\python.exe simulator/generate_history.py --days 30 --rides-per-day 5000 --gps-interval 60 --end-date 2026-07-07
.\.venv\Scripts\python.exe ingestion/load_postgres.py
.\.venv\Scripts\python.exe ingestion/load_gps_history.py
```

Vérifier les chevauchements et les volumes après chaque lot. Ce scénario neuf ne reproduit pas exactement les données de l'instance réparée. `repair_history_dec03.py` est un correctif spécifique à l'ancien historique du 3 décembre, pas une étape standard. Ne pas modifier les fichiers JSONL déjà ingérés : le registre local suit leur empreinte. Sauvegarder base, fichiers et registre ensemble ; une restauration cohérente doit être testée avant exploitation réelle.

Test événementiel :

```powershell
.\.venv\Scripts\python.exe simulator/simulate_continuous.py --test --max-rides 3 --gps-interval 10
.\.venv\Scripts\python.exe ingestion/load_postgres.py
.\.venv\Scripts\python.exe ingestion/load_kafka.py
```

En mode normal : `--rides-per-day 5000 --gps-interval 60` (objectif moyen, non garanti). Les trajets restent en temps réel même en mode test. Vérifier Kafka avant de lancer le simulateur. En cas d'échec, contrôler les courses actives et chauffeurs BUSY ; ne pas supprimer les données à l'aveugle.

## 4. Spark sous Ubuntu

Installer Java 17 et Python 3.11 dans WSL2. Le projet utilise un environnement Linux indépendant. Exemple une fois Python 3.11 disponible :

```bash
cd /mnt/c/Users/riadb/VTC-Data-Platform
python3.11 -m venv "$HOME/.venvs/vtc-spark"
source "$HOME/.venvs/vtc-spark/bin/activate"
python -m pip install -r spark/requirements.txt
mkdir -p spark/jars "$HOME/spark_temp"
```

Récupérer le connecteur officiel Spark BigQuery `spark-3.5-bigquery-0.46.1.jar` depuis les releases de https://github.com/GoogleCloudDataproc/spark-bigquery-connector ; vérifier le fichier téléchargé et le placer dans `spark/jars/`. Le JAR n'est pas dans Git.

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export GOOGLE_APPLICATION_CREDENTIALS=/mnt/c/Users/riadb/AppData/Roaming/gcloud/application_default_credentials.json
export SPARK_LOCAL_DIRS="$HOME/spark_temp"
python spark/test_spark.py
python spark/test_spark_bigquery.py
python spark/process_gps.py --mode full
```

Utiliser `--mode full` uniquement pour la première construction ou une reconstruction planifiée. Ensuite : `python spark/process_gps.py --mode incremental`. Traiter les lots progressivement si l'espace disque est limité. L'état du watermark est conservé dans BigQuery. Ne pas lancer deux traitements concurrents.

## 5. dbt

Créer `%USERPROFILE%\.dbt\profiles.yml` local :

```yaml
vtc_platform:
  target: dev
  outputs:
    dev:
      type: bigquery
      method: oauth
      project: vtc-projet-516813
      dataset: vtc_analytics
      location: US
      threads: 4
      job_execution_timeout_seconds: 300
      job_retries: 1
      priority: interactive
```

```powershell
cd dbt
..\.venv-dbt\Scripts\dbt.exe debug
..\.venv-dbt\Scripts\dbt.exe build
cd ..
```

Les 19 modèles et 37 tests ont été exécutés avec succès sur l'instance de référence. La version Core testée est une bêta : conserver les versions validées ou retester après mise à jour.

## 6. Bruin

Sous Ubuntu, installer Bruin CLI (documentation : https://getbruin.com/docs/). Le dépôt doit être initialisé dans Git. Créer `.bruin.yml` local à la racine :

```yaml
default_environment: default
environments:
  default:
    connections:
      google_cloud_platform:
        - name: bigquery-default
          project_id: vtc-projet-516813
          use_application_default_credentials: true
```

```bash
export PATH="$HOME/.local/bin:$PATH"
bruin connections test --name bigquery-default
bruin validate bruin/
bruin run --only checks bruin/
```

Le contrôle historique attend 180 journées de 5 000 demandes : il échouera volontairement sur un jeu de test réduit. Les 16 contrôles sont bloquants et s'appliquent après les chargements et dbt.

## 7. Kestra

Instance locale déjà testée : conteneur `vtc-kestra`, port hôte 18080, H2 et stockage sur deux volumes nommés. Pour une nouvelle installation locale uniquement :

```powershell
docker run -d --name vtc-kestra --user=root --restart unless-stopped -p 127.0.0.1:18080:8080 -v vtc_kestra_storage:/app/storage -v vtc_kestra_db:/app/data kestra/kestra:2.0.15 server local
```

Le tag exact doit être disponible ; l'exécution d'origine utilisait `latest` et a affiché 2.0.15. Créer le compte admin local dans l'interface. Configurer OpenSSH Server Windows et une clé dédiée, avec accès restreint au réseau nécessaire ; privilégier un compte non administrateur pour une installation durable. La configuration testée utilisait le compte Windows local et une clé dans `/root/.ssh/kestra_vtc`, avec permissions 600, ainsi que la vérification de la clé d'hôte. Ne jamais versionner la clé, ne pas la copier dans une image publiée. Vérifier l'identité de l'hôte avant d'ajouter sa clé à `known_hosts`. La clé et le client SSH devront être restaurés si le conteneur est recréé. Voir https://learn.microsoft.com/windows-server/administration/openssh/openssh_install_firstuse pour la configuration système.

Adapter `kestra/run_ubuntu.sh` et `kestra/vtc_pipeline.yml` aux chemins et au compte local. Tester depuis le conteneur les commandes SSH Windows et WSL avant d'importer le YAML. Importer le workflow dans Flows, enregistrer et exécuter manuellement. Les cinq tâches doivent réussir. Ne pas lancer le pipeline manuellement en parallèle d'une exécution planifiée.

Planification `*/5 * * * *`, concurrence 1, CANCEL ; `disabled: true` est la configuration de livraison prudente. Activer temporairement avec `disabled: false` dans l'éditeur Kestra puis Save, vérifier une exécution issue du trigger, puis désactiver. Avec un cycle observé de 4 min 48 s, la marge est faible ; envisager ingestion et transformations à des cadences distinctes. Les contrôles historiques répétés entraînent des coûts.

## 8. Dashboard et GitHub

```powershell
.\.venv-dashboard\Scripts\python.exe -m streamlit run dashboard/app.py --server.address 127.0.0.1
```

Ouvrir http://127.0.0.1:8501. Le cache de 300 secondes expire lors d'une nouvelle interaction ; le bouton force la relecture. Les requêtes portent sur les deux tables KPI et sont plafonnées à 100 Mo par requête. Les filtres de zones/heures concernent seulement l'onglet correspondant. Le dashboard n'est pas un service public.

GitHub Actions se déclenche sur push, pull request ou manuellement. Vérifications statiques seulement. Garder `.env`, `.bruin.yml`, clés SSH, ADC, fichiers GPS, sauvegardes et environnements virtuels hors Git. Vérifier les secrets en contenu avant toute publication ; des identifiants locaux de démonstration peuvent être présents dans Compose et doivent être changés avant un déploiement externe.

## 9. Dépannage

| Symptôme | Diagnostic / action |
|---|---|
| Kafka ou Kestra ne peut pas réserver un port | `netstat -ano`, `netsh interface ipv4 show excludedportrange protocol=tcp` ; vérifier les plages Windows. Kestra utilise 18080. |
| H2 AccessDeniedException | Contrôler les permissions du volume Kestra. Le prototype local a utilisé root. |
| Spark No space left on device | Utiliser `SPARK_LOCAL_DIRS=$HOME/spark_temp`, vérifier le disque physique et le stockage WSL. |
| Bruin no git repository found | Vérifier le dépôt Git et la présence de `.bruin.yml` à sa racine. |
| Streamlit No module named streamlit | Utiliser `.venv-dashboard`, non `.venv-dbt`. |
| SSH échoue | Vérifier service sshd, pare-feu, clé, permissions et empreinte de l'hôte. |
