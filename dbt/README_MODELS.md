# Modèles VTC dbt
Décompresser dans le dossier dbt existant. Ne remplace ni dbt_project.yml ni profiles.yml.
Exécuter dbt parse, puis dbt build. Modèles staging en vues; marts et KPI en tables reconstruites à chaque build.
Grain fct_rides: une course; paiements agrégés par course avant jointure. Dimensions en état courant, sans SCD2. Aucun nom ni email client exposé.
KPI quotidiens par date de demande locale America/Toronto, sauf GPS par date de l'événement. Revenus encaissés = paiements CAPTURED, sans déduction de remboursements. Revenus chauffeurs = gains théoriques des courses terminées. Panier = montant encaissé / courses avec paiement capturé. Les ratios sont des fractions, pas des pourcentages. Pour périodes multiples, recalculer avec sommes des numérateurs et dénominateurs; ne pas moyenner les ratios quotidiens. Les tests d'intégration peuvent révéler des divergences de schéma ou de données.
