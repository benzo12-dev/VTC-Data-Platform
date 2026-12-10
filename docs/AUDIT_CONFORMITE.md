# Audit de conformité — état au 8 décembre 2026

**Périmètre.** La grille reprend les exigences connues dans les échanges du projet ; le document officiel complet du professeur n'a pas été retrouvé parmi les sources accessibles. Elle ne remplace pas une comparaison clause par clause avec l'énoncé original.

| Exigence connue | État | Preuve / action |
|---|---|---|
| 500 chauffeurs et 20 000 clients | Validé | Comptages PostgreSQL/BigQuery |
| Six mois simulés / 5 000 courses par jour | Validé pour 180 jours | 900 000 demandes, 8 juin – 4 décembre ; minimum et maximum journaliers 5 000 |
| PostgreSQL transactionnel | Validé | Schéma et données contrôlés |
| Kafka et événements temps réel | Validé sur test | 4 topics, 3 courses simultanées terminées |
| Débit continu de 5 000 demandes/jour | Partiel | Paramétré ; test prolongé non réalisé |
| dlt, ingestion incrémentale | Validé sur exécutions | Scripts PostgreSQL, Kafka, JSONL |
| Cadence d'ingestion 1–5 min | Partiel | Cron 5 min configuré ; cadence soutenue non démontrée |
| BigQuery RAW / PROCESSED | Validé | Comptages et conservation des événements |
| Spark : nettoyage, zones, anomalies, trajectoires | Validé | Full et incrémental ; contrôle des trajectoires |
| Modèle en étoile dbt | Validé | 6 dimensions, 2 faits ; 19 modèles au total |
| 10 KPI | Validé techniquement | Deux tables KPI et quatre onglets Streamlit ; définitions à comparer avec l'énoncé |
| Bruin qualité | Validé | 16 contrôles SQL réussis |
| Bruin gouvernance | Partiel | Description d'assets ; catalogue détaillé, ownership, règles de fraîcheur non attestés |
| Kestra orchestration | Validé sur lancement manuel | 5 tâches SUCCESS en 4 min 48,53 s |
| Kestra déclenchement automatique | À confirmer | Cron configuré, désactivé après manipulation ; aucune exécution planifiée attestée |
| Looker Studio ou Metabase | Partiel / substitution | Connexion Looker Studio établie, rapport complet réalisé sous Streamlit ; obtenir accord du professeur ou terminer le rapport exigé |
| GitHub | Validé | Push main et état synchronisé |
| GitHub Actions CI/CD | Partiel | CI statique réussie deux fois ; aucun CD automatique démontré |
| Documentation | Préparée | README, guide, rapport et captures à publier |

## Checklist de remise

- [ ] Vérifier le cahier des charges original et les définitions exactes des KPI.
- [ ] Confirmer l'acceptation de Streamlit ou compléter Looker Studio/Metabase.
- [ ] Si requis, activer temporairement le cron et conserver la preuve d'une exécution automatique réussie ; le désactiver ensuite pour éviter les coûts.
- [ ] Tester les filtres, le rafraîchissement et l'export CSV du dashboard.
- [ ] Confirmer que les 3 courses du premier essai Kafka échoué sont correctement clôturées et documentées.
- [ ] Vérifier les secrets dans les fichiers et l'historique Git ; remplacer toute valeur sensible exposée.
- [ ] Donner au correcteur l'accès au dépôt privé si demandé.
- [ ] Si CD ou gouvernance avancée sont obligatoires, les implémenter avant la remise.
- [ ] Publier la documentation et vérifier à nouveau GitHub Actions.

## Risques d'exploitation

Les deux écritures PostgreSQL/Kafka ne sont pas atomiques. Un crash peut laisser des écarts. La clé SSH du conteneur n'est pas persistante à sa recréation ; accès administrateur et root à limiter. Les données Kafka doivent être protégées par une configuration de persistance vérifiée. Les contrôles complets et les reconstructions périodiques peuvent consommer des crédits BigQuery ; l'exécution toutes les cinq minutes laisse une marge faible. Les scripts dépendent de chemins locaux, du projet GCP et d'une version bêta de dbt Core. Les procédures de reprise après sinistre, le déploiement reproductible sur une autre machine et les performances en charge n'ont pas été validés.
