import subprocess
from datetime import date
from pathlib import Path

import duckdb
import requests
from prefect import task


@task(
    retries=3,
    retry_delay_seconds=10,
    description="Télécharge le CSV brut depuis data.gouv",
)
def telecharger_csv(date_cible: date) -> str:
    # --- 1. Paramétrage dynamique de la date ---
    # On prend la date d'hier (J-1) car le fichier du jour même n'est peut-être
    # pas encore déposé ou complet sur le serveur de l'INERIS.
    base_url = "https://files.data.gouv.fr/ineris/lcsqa/concentrations-de-polluants-atmospheriques-reglementes/temps-reel"
    annee = date_cible.year
    nom_csv = f"FR_E2_{date_cible}.csv"
    url = f"{base_url}/{annee}/{nom_csv}"

    # --- 2. Préparation des dossiers ---
    # On crée un sous-dossier 'data/raw' pour stocker le CSV brut
    Path("data/raw").mkdir(parents=True, exist_ok=True)
    chemin_csv = f"data/raw/{nom_csv}"

    # --- 3. Téléchargement du CSV ---
    print(f"Récupération de {url}...")
    reponse = requests.get(url, timeout=30)
    reponse.raise_for_status()

    with Path(chemin_csv).open("wb") as f:
        f.write(reponse.content)
    print(f"CSV sauvegardé sous : {chemin_csv}")

    return chemin_csv


@task(description="Convertit le CSV en Parquet avec DuckDB")
def convertir_vers_parquet(chemin_csv: str, date_cible: date) -> str:
    Path("data/parquet").mkdir(parents=True, exist_ok=True)
    chemin_parquet = f"data/parquet/FR_E2_{date_cible}.parquet"

    print("Conversion en Parquet optimisé...")
    con = duckdb.connect(database=":memory:")

    # On utilise une base en mémoire temporaire
    con.sql(f"""
        COPY (SELECT * FROM read_csv_auto('{chemin_csv}'))
        TO '{chemin_parquet}' (FORMAT PARQUET);
    """)
    con.close()

    return chemin_parquet


@task(description="Exécute les transformations et les tests dbt")
def executer_dbt():
    dossier_transform = Path(__file__).parent.parent / "transform"
    print("Lancement de dbt build (modèles + tests)...")

    # check=True lève une exception si un test ou un modèle échoue,
    # ce qui permet à Prefect de marquer la tâche comme FAILED.
    subprocess.run(
        ["dbt", "build", "--profiles-dir", "."],
        cwd=dossier_transform,
        check=True,
    )
    print("Modèles et tests dbt validés.")
