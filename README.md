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

```bash
.
├── dashboard/
│   └── app.py                    # Dashboard Streamlit
├── data/
│   ├── parquet/                  # Data Lake local (fichiers quotidiens .parquet)
│   └── raw/                      # Archives des CSV bruts téléchargés
├── pipelines/
│   ├── __init__.py
│   ├── __main__.py               # Pour lancer avec et sans arguments
│   ├── extract.py                # Les tasks Prefect
│   └── flows.py                  # Les flows Prefect
├── tests/                        # Tests à venir
│   ├── conftest.py               # Fixtures partagées (payloads fictifs, mocks)
│   └── test_extract.py           # Tests unitaires de pipelines/extract.py
├── transform/                    # Projet dbt
│   ├── models/
│   │   ├── staging/
│   │   │   └── stg_air_quality.sql
│   │   ├── silver/
│   │   │   └── silver_air_quality.sql
│   │   ├── marts/
│   │   │   └── mart_daily_pollution.sql
│   │   └── schema.yml            # Documentation et tests génériques
│   ├── tests/                    # Tests singuliers SQL
│   │   └── assert_positive_concentrations.sql
│   ├── dbt_project.yml           # Configuration du projet dbt
│   └── profiles.yml              # Connexion dbt à DuckDB
├── .sqlfluff                     # Config SQLFluff
├── analytics.duckdb              # Base de données analytique générée par dbt
├── prek.toml                     # Pre-commits hooks avec Prek
├── pyproject.toml                # Config projet, config Ruff
└── README.md
```

---

## Prérequis
* Python 3.10 ou supérieur
* Git

---

## Installation
1. Cloner le dépôt :

```Bash
git clone https://github.com/nicolasmerinian/air-quality-elt-pipeline.git

cd air-quality-elt-pipeline
```

2. Créer et activer un environnement virtuel :

```Bash
py -3.12 -m venv .venv

# Sur Linux / macOS :
source .venv/bin/activate

# Sur Windows :
.venv\Scripts\activate
```

3. Installer les dépendances :

```Bash
pip install -r requirements.in
```

---

## Utilisation

1. Exécuter le pipeline manuellement (run immédiat)

Pour ingérer la journée d'hier et compiler tous les modèles et tests :

```Bash
python -m pipelines
```

Pour rattraper une date historique spécifique (backfill) :

```Bash
python -m pipelines -d 2026-10-14
```

2. Lancer la planification quotidienne (Production locale)
Dans un premier terminal, démarrer l'interface Prefect :

```Bash
prefect server start
```

Le tableau de bord est accessible sur http://127.0.0.1:4200.

Dans un second terminal, lancer le processus d'écoute planifié :

```Bash
python -m pipelines.flows
```

Le flow s'exécutera automatiquement chaque matin à 06h00.

3. Pour accéder au dashboard :

```Bash
streamlit run dashboard/app.py
```

Puis dans le navigateur :

```Text
http://localhost:8501/
```

---

## Commandes dbt
Pour exécuter uniquement la couche de transformation et les tests :

```Bash
cd transform

# Compiler les modèles et créer les tables dans DuckDB
dbt run --profiles-dir .

# Exécuter les tests de qualité de données
dbt test --profiles-dir .

# Exécuter modèles et tests d'un bloc
dbt build --profiles-dir .
```
---

## Générer et ouvrir la documentation interactive avec le graphe de lignage

```Bash
dbt docs generate --profiles-dir .
dbt docs serve --profiles-dir .
```

---

## Interroger les données finales

La table mart peut être requêtée directement en Python ou via la CLI DuckDB :

```Python
import duckdb

con = duckdb.connect("transform/analytics.duckdb")
df = con.sql("""
    SELECT
        date_mesure,
        nom_site,
        polluant,
        concentration_moyenne,
        concentration_max,
        unite_mesure
    FROM mart_daily_pollution
    ORDER BY concentration_moyenne DESC
    LIMIT 10
""").df()

print(df)
```

---

## Source des données

**Diffuseur** : Laboratoire Central de Surveillance de la Qualité de l'Air (LCSQA) / INERIS.

**Licence** : Licence Ouverte / Open Licence 2.0.

**Flux** : Fichiers journaliers de concentrations horaires réglementées en temps réel (data.gouv.fr).
