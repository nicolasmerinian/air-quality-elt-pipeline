# Pipeline ELT — Qualité de l'Air (LCSQA / INERIS)

Pipeline de données automatisé collectant, archivant et modélisant quotidiennement les mesures de concentrations de polluants atmosphériques en France (données ouvertes du LCSQA / INERIS publiées sur *data.gouv.fr*).

Le projet s'appuie sur la « Modern Data Stack » locale : extraction Python, stockage analytique Parquet/DuckDB, modélisation dbt et orchestration Prefect.

---

## Architecture globale

Le projet suit une logique **ELT** (*Extract, Load, Transform*) structurée selon l'architecture médaillon :

1. **Extract & Load (Python & DuckDB) :**
   * Récupération automatique du fichier CSV temps réel du jour `J-1` (`FR_E2_YYYY-MM-DD.csv`).
   * Conversion et archivage sous format colonnaire compressé `.parquet` via le moteur en mémoire de DuckDB.
2. **Transform (dbt & DuckDB) :**
   * **Bronze / Staging (`stg_air_quality`) :** Lecture directe des fichiers Parquet, normalisation des noms de colonnes en *snake_case* et typage strict (`TIMESTAMP`, `DOUBLE`).
   * **Silver (`silver_air_quality`) :** Nettoyage métier, exclusion des anomalies physiques (concentrations négatives), conservation des mesures valides (`validité` 1 ou 4), exclusion des rejets (`code qualité = R`) et déduplication sur clé composite.
   * **Gold / Marts (`mart_daily_pollution`) :** Table analytique agrégée calculant la moyenne journalière, la valeur maximale et la complétude des mesures par station, polluant et typologie d'influence (Fond, Trafic, Industrielle).
3. **Data Quality & Tests (dbt) :**
   * Tests génériques d'intégrité (`not_null`, `accepted_values`).
   * Test singulier de cohérence physique (contrôle de non-négativité des concentrations moyennes).
4. **Orchestration & Résilience (Prefect) :**
   * Gestion automatique des réessais réseau (*retries*).
   * Planification quotidienne à 06h00 via un cron natif.
   * Suivi des exécutions et alertes via l'interface web locale Prefect.

---

## Structure du dépôt

```text
.
├── data/
│   ├── parquet/                  # Data Lake local (fichiers quotidiens .parquet)
│   └── raw/                      # Archives des CSV bruts téléchargés
├── transform/                    # Projet dbt
│   ├── models/
│   │   ├── staging/
│   │   │   └── stg_air_quality.sql
│   │   ├── silver/
│   │   │   └── silver_air_quality.sql
│   │   ├── marts/
│   │   │   └── mart_daily_pollution.sql
│   │   └── schema.yml            # Documentation et tests génériques
│   ├── tests/
│   │   └── assert_positive_concentrations.sql  # Test singulier SQL
│   ├── dbt_project.yml           # Configuration du projet dbt
│   └── profiles.yml              # Connexion dbt à DuckDB
├── analytics.duckdb              # Base de données analytique générée par dbt
├── pipeline.py                   # Flow d'orchestration Prefect
└── README.md
