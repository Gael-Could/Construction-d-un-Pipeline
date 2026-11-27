# Pipeline Medallion — Billetterie, Événements et Lieux de Festivals (PySpark)

Ce dépôt contient la conception, l'implémentation et la recette d'un pipeline de données par lots (*batch*) structuré selon une architecture **Medallion** (**Bronze**, **Silver**, **Gold**) en **PySpark**, afin de transformer des données brutes de billetterie et de référentiels en indicateurs décisionnels fiables et réconciliés.

## Architecture et couches Medallion

Le pipeline s'appuie sur trois couches persistées au format **Parquet** à partir des sources situées dans `data/raw` (`billetterie.csv`, `evenements.json` et `lieux.csv`) :

* **Bronze (`data/bronze`)** : ingestion brute des sources avec contrôle de schéma et ajout de métadonnées techniques d'audit (date d'ingestion, fichier source, système source), sans transformation métier.
  * Entrée de référence de billetterie : **6 010** lignes (`data/bronze/billetterie`).
* **Silver (`data/silver`)** : harmonisation des types, dédoublonnage, contrôle des règles métier, séparation des anomalies et jointures avec les référentiels événements et lieux.
  * `billetterie_clean` : **5 935** lignes conformes.
  * `rejets_billetterie` : **75** lignes non conformes isolées pour audit (`5 935 + 75 = 6 010`, taux de rejet de `1,25 %`).
  * `ventes_enrichies` : **5 935** lignes enrichies totalisant **419 922,00 €** de chiffre d'affaires validé (`ca_valide`), avec conservation des ventes sans correspondance de lieu sous `lieu_inconnu`.
* **Gold (`data/gold`)** : agrégations analytiques prêtes pour le pilotage et la visualisation :
  * `kpi_evenements` (**12** événements)
  * `kpi_lieux_regions` (**8** lieux/régions)
  * `kpi_canaux_categories` (**16** segments canal/catégorie)
  * `kpi_quotidien` (**166** jours de série temporelle)

## Structure du projet

```text
festivals/
├── data/
│   ├── raw/                  # Sources brutes (billetterie.csv, evenements.json, lieux.csv)
│   ├── bronze/               # Données brutes + métadonnées (Parquet)
│   ├── silver/               # Données nettoyées, rejets et ventes_enrichies (Parquet)
│   ├── gold/                 # Tables KPI agrégées (Parquet)
│   └── exports/              # Exports CSV (UTF-8-SIG) et classeur kpi_medallion_gold.xlsx
├── logs/                     # Journaux d'exécution du pipeline
├── src/
│   ├── config/               # Paramètres et chemins (settings.py)
│   ├── bronze/               # Modules d'ingestion Bronze
│   ├── silver/               # Modules de nettoyage, rejets et enrichissement Silver
│   ├── gold/                 # Modules de calcul des indicateurs Gold
│   └── qualite/              # Contrôles qualité et notebook de recette (controles.ipynb)
└── README.md