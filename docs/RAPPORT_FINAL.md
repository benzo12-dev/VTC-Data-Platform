# Rapport de réalisation — VTC Data Platform

**Riad Benzorai | 8 décembre 2026 | Projet universitaire de Data Engineering**

## 1. Résumé

Le projet met en œuvre une plateforme analytique alimentée par des transactions et des événements GPS synthétiques. Le périmètre géographique couvre dix zones de Montréal et ses environs. L'objectif est de démontrer l'intégration de sources hétérogènes, le traitement distribué, la modélisation décisionnelle, la qualité et l'orchestration. Le prototype fonctionne localement sous Windows, WSL2 et Docker, avec BigQuery comme entrepôt cloud.

## 2. Conception et réalisation

### 2.1 Sources et simulation

PostgreSQL contient les référentiels clients, chauffeurs, véhicules et zones ainsi que les courses et paiements. L'historique génère 5 000 demandes par jour, avec une distribution horaire pondérée. Les courses terminées disposent de coordonnées interpolées et de paiements simulés. La sélection des chauffeurs tient compte des intervalles d'occupation. Le simulateur continu publie quatre familles d'événements Kafka : courses, GPS, paiements et changements de statut des chauffeurs. Les tests ont démontré trois courses simultanées et un paiement échoué prévu par le modèle.

### 2.2 Ingestion et traitement

Les scripts dlt alimentent RAW à partir de PostgreSQL, Kafka et JSONL. Les mises à jour transactionnelles sont chargées par curseur `updated_at` et fusionnées par identifiant. L'ingestion Kafka utilise les offsets et une clé d'événement ; l'historique JSONL utilise un registre d'empreintes. Spark lit les positions GPS, élimine les doublons d'identifiant, vérifie les coordonnées, calcule les distances de Haversine, détecte les anomalies temporelles et de vitesse, attribue les zones et agrège les trajectoires. Le seuil de vitesse est de 130 km/h et celui du retard de production de 120 secondes. Le mode incrémental retraite les courses touchées par les nouvelles positions et publie les résultats avec mise à jour du watermark. Une fenêtre de dix minutes permet de reprendre des données proches de la limite précédente.

### 2.3 Modèle analytique

Le dataset `vtc_analytics` comprend neuf vues staging, six dimensions (clients, chauffeurs, véhicules, zones, date, heure), deux tables de faits (courses et paiements) et deux tables KPI (`kpi_daily`, `kpi_zone_hour`). Le grain de `fct_rides` est une demande, y compris annulée. `fct_payments` a pour grain le paiement. Les dimensions sont à état courant. Les dates métier sont exprimées dans le fuseau America/Toronto.

| KPI | Définition |
|---|---|
| Demandes | Nombre de courses, tous statuts |
| Revenus encaissés | Somme des montants capturés, bruts de remboursements |
| Annulations | Courses annulées / demandes |
| Durée moyenne | Durée cumulée des courses terminées / nombre de durées valides |
| Distance moyenne | Distance cumulée / nombre de distances valides des courses terminées |
| Panier moyen | Revenus encaissés / courses avec paiement capturé |
| Gains chauffeurs | Somme des gains des courses terminées |
| Réussite paiements | Paiements capturés / tentatives |
| Demande par zone et heure | Nombre de demandes par zone de départ et heure locale |
| Anomalies GPS | Nombre d'anomalies / positions nettoyées et anomalies |

Les ratios sont calculés à partir des numérateurs et dénominateurs agrégés, et non par moyenne simple des ratios quotidiens. Les revenus sont rattachés à la date de demande de la course, et les GPS à la date de l'événement.

### 2.4 Orchestration et qualité

Kestra exécute successivement ingestion PostgreSQL, ingestion Kafka, Spark incrémental, `dbt build` et contrôles Bruin. La connexion SSH réutilise les environnements Windows et WSL. Les 37 tests dbt couvrent notamment unicité, non-nullité, relations et chronologie ; les 16 contrôles Bruin portent sur les couches RAW, PROCESSED et ANALYTICS. GitHub Actions effectue les validations statiques lors des pushes et pull requests.

## 3. Résultats et preuves

### 3.1 Historique au terme du chargement initial

| Indicateur | Résultat observé |
|---|---:|
| Période | 2026-06-08 au 2026-12-04 |
| Journées | 180 |
| Demandes historiques | 900 000 |
| Total avec démonstration initiale | 900 001 |
| Terminées (avec démonstration) | 764 956 |
| Annulées | 135 045 |
| Chevauchements | 0 |
| GPS historiques | 18 289 149 |
| GPS nettoyés (historique et démo) | 18 289 150 |
| Anomalies isolées | 9 |
| Trajectoires | 764 956 |
| Trajectoires orphelines / incohérences chauffeur | 0 / 0 |

![Volumes BigQuery](screenshots/bigquery_volumes.webp)

*Figure 1 — Volumes RAW et PROCESSED à la fin du chargement historique.*

![Intégrité référentielle des trajectoires](screenshots/trajectory_integrity.webp)

*Figure 2 — Contrôle des 764 956 trajectoires.*

### 3.2 Validation des transformations et de l'orchestration

Le journal du 8 décembre confirme `PASS=56 WARN=0 ERROR=0 SKIP=0` pour dbt (19 modèles et 37 tests, 38,09 s). Bruin affiche `16 succeeded` en 3,695 s. La conservation exacte des identifiants GPS entre RAW et PROCESSED est vérifiée par le contrôle Bruin.

| Tâche Kestra | Durée |
|---|---:|
| PostgreSQL | 63,32 s |
| Kafka | 22,94 s |
| Spark | 131,44 s |
| dbt | 62,73 s |
| Bruin | 5,65 s |
| Exécution globale | 288,53 s |

![Exécution Kestra réussie](screenshots/kestra.webp)

*Figure 3 — Première exécution manuelle complète : cinq tâches réussies.*

### 3.3 Dashboard

Le tableau de bord du 8 décembre affiche 900 007 demandes, 764 959 courses terminées, 18 289 433 positions GPS et neuf anomalies. Ces valeurs incluent les tests effectués après la génération historique. Les revenus et taux sont synthétiques, en CAD.

![Dashboard global](screenshots/dashboard.webp)

*Figure 4 — Indicateurs globaux.*

![Activité](screenshots/activite.webp)

*Figure 5 — Demande quotidienne, répartition des statuts et durée.*

![Finances](screenshots/finances.webp)

*Figure 6 — Revenus encaissés, gains chauffeurs et panier moyen.*

![Zones et heures](screenshots/zones.webp)

*Figure 7 — Demande par zone et heure, avec pics matin et soir.*

![Qualité GPS](screenshots/gps.webp)

*Figure 8 — Volumes GPS et anomalies. La chute en fin de période vient de l'arrêt de la génération historique, pas d'une baisse commerciale réelle.*

### 3.4 Intégration continue

![GitHub Actions](screenshots/ci.webp)

*Figure 9 — Deux exécutions CI réussies (13 et 16 secondes).*

## 4. Difficultés et corrections

- Des chevauchements de chauffeurs dans la première version historique ont été corrigés ; l'audit PostgreSQL final en dénombre zéro.
- L'exécution Spark sous Windows a rencontré des problèmes Hadoop et de processus Python ; le traitement a été déplacé vers Ubuntu WSL2 avec Java 17.
- Le stockage temporaire Spark a saturé ; le dossier de travail a été déplacé vers le système de fichiers Linux.
- Windows a réservé le port Kafka 9092 ; après reconfiguration réseau, le port est redevenu disponible. Kestra a été publié sur 18080 plutôt que 8080.
- Les permissions du volume H2 de Kestra ont empêché son démarrage ; le prototype local a été exécuté avec root.
- Bruin exige des noms BigQuery qualifiés ; les trois assets ont été renommés et validés.

## 5. Limites et perspectives

Le débit continu de 5 000 demandes/jour n'a pas été mesuré sur 24 heures. Les trajets GPS sont des interpolations et les données ne sont pas représentatives du réseau routier réel. Une panne entre PostgreSQL et Kafka peut créer des divergences ; un transactional outbox améliorerait la fiabilité. Le registre GPS est local et le watermark Spark peut provoquer des retraitements. Les dimensions ne sont pas historisées, les remboursements ne sont pas déduits, et les reconstructions dbt ainsi que certains contrôles parcourent tout l'historique. Le pipeline CI est statique, sans déploiement continu. Les accès SSH et la configuration Kestra root nécessitent un durcissement avant production. L'activation du déclencheur est réversible ; une exécution planifiée réussie n'a pas été documentée. Le dashboard Streamlit est une alternative à valider académiquement si Looker Studio ou Metabase est imposé.

## 6. Conclusion

La chaîne de données est opérationnelle de bout en bout sur l'instance de référence, avec 900 000 demandes historiques, plus de 18 millions de positions GPS, un modèle analytique, 53 contrôles qualité réussis et une orchestration manuelle validée. Les résultats démontrent les principales capacités techniques du prototype, sans constituer une certification de production ni une validation exhaustive du cahier des charges officiel. L'audit joint identifie les éléments à compléter avant la remise.
