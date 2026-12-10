# VTC Data Platform

Plateforme de Data Engineering de bout en bout pour une activité de transport VTC simulée à Montréal. Projet universitaire de Riad Benzorai — état au 8 décembre 2026.

## Résultats validés

| Indicateur | Résultat |
|---|---:|
| Historique | 900 000 demandes, 180 jours, 5 000/jour |
| Période historique | 8 juin – 4 décembre 2026 |
| Référentiels | 20 000 clients, 500 chauffeurs, 500 véhicules, 10 zones |
| GPS historiques | 18 289 149 |
| Chevauchements historiques de courses | 0 |
| Modèles dbt | 19 (9 vues, 10 tables) |
| Tests dbt / Bruin | 37 / 16 réussis |
| Kestra | 5 tâches réussies en 4 min 48,53 s |
| GitHub Actions | 2 exécutions réussies |

## Architecture

```mermaid
flowchart TD
  H[Historique Python] --> P[(PostgreSQL)]
  H --> J[Fichiers GPS JSONL]
  S[Simulateur continu] --> P
  S --> K[Kafka : 4 topics]
  P --> D[dlt]
  K --> D
  J --> D
  D --> R[(BigQuery RAW)]
  R --> SP[Spark : GPS et trajectoires]
  SP --> PR[(BigQuery PROCESSED)]
  R --> DBT[dbt]
  PR --> DBT
  DBT --> A[(BigQuery ANALYTICS)]
  R --> B[Bruin : contrôles]
  PR --> B
  A --> B
  A --> V[Streamlit]
  O[Kestra] -. orchestre .-> D
  O -.-> SP
  O -.-> DBT
  O -.-> B
  CI[GitHub Actions] -. validation statique .-> O
```

## Stack technique

PostgreSQL 17, Apache Kafka 4.0.1, Python, dlt, Google BigQuery (US), Spark 3.5.7 et Java 17 sous WSL2, dbt Core 1.13.0-b1 / dbt-bigquery 1.12.5, Bruin 0.11.849, Kestra 2.0.15, Streamlit et Plotly, GitHub Actions.

## Organisation du dépôt

```text
infrastructure/  Schéma PostgreSQL
simulator/       Référentiels, historique et simulation continue
kafka/           Création des topics
ingestion/       Pipelines dlt PostgreSQL, Kafka et JSONL
spark/           Traitements GPS et trajectoires
dbt/             Sources, staging, dimensions, faits, KPI et tests
bruin/           Contrôles qualité SQL
kestra/          Workflow et script Ubuntu
dashboard/       Application Streamlit
.github/         Intégration continue
docs/            Guide, rapport, preuves et audit
```

## Démarrage sur l'environnement déjà configuré

Depuis la racine, dans PowerShell :

```powershell
docker compose start
docker start vtc-kestra
.\.venv-dashboard\Scripts\python.exe -m streamlit run dashboard/app.py --server.address 127.0.0.1
```

Dashboard : <http://127.0.0.1:8501>. Kestra : <http://localhost:18080>. Lancer manuellement `vtc.platform.vtc_data_pipeline` dans Kestra pour actualiser les tables. Le déclencheur périodique est désactivé par défaut pour maîtriser les coûts.

Pour une nouvelle installation, consulter le [guide technique](docs/GUIDE_TECHNIQUE.md). Ne pas régénérer les données sur une instance déjà alimentée.

## Dashboard

![Vue globale Streamlit](docs/screenshots/dashboard.webp)

Les dix indicateurs couvrent le volume, les revenus encaissés bruts, les annulations, la durée, la distance, le panier moyen, les gains chauffeurs, les paiements, la demande par zone/heure et les anomalies GPS. Les moyennes et taux globaux sont pondérés. Les données sont synthétiques et les résultats financiers ne représentent pas une activité réelle.

## Qualité et exploitation

Les pipelines dlt utilisent des chargements incrémentaux et des clés de fusion ; Spark retraite les courses affectées avec une fenêtre de sécurité de dix minutes. Bruin vérifie notamment la conservation des identifiants GPS entre RAW et PROCESSED. GitHub Actions valide la syntaxe Python, YAML, Bash et Docker Compose sans accéder aux secrets GCP.

## Documentation et limites

- [Guide technique](docs/GUIDE_TECHNIQUE.md)
- [Rapport de réalisation et preuves](docs/RAPPORT_FINAL.md)
- [Audit de conformité](docs/AUDIT_CONFORMITE.md)

Prototype local, non destiné à la production. La simulation continue a été testée sur trois courses simultanées, pas sur 24 heures. La planification Kestra à cinq minutes est configurée mais son déclenchement automatique réussi n'est pas attesté. Streamlit est fonctionnel ; son acceptation à la place de Looker Studio ou Metabase reste à confirmer. Le CI ne déploie pas automatiquement le projet. Les fichiers privés, données et clés ne doivent jamais être publiés.
