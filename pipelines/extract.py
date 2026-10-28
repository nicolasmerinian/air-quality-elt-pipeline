import subprocess
from datetime import date
from pathlib import Path

import duckdb
import requests
from prefect import task


# Create url to fetch data from API
def create_api_url(date_cible: date) -> str:
    base_url = "https://files.data.gouv.fr/ineris/lcsqa/concentrations-de-polluants-atmospheriques-reglementes/temps-reel"
    annee = date_cible.year
    nom_csv = f"FR_E2_{date_cible}.csv"
    return f"{base_url}/{annee}/{nom_csv}"


def fetch_data_from_api(api_url: str) -> bytes:
    response = requests.get(api_url, timeout=30)
    response.raise_for_status()
    return response.content


@task(
    retries=3,
    retry_delay_seconds=10,
    description="Télécharge le CSV brut depuis data.gouv",
)
def telecharger_csv(date_cible: date, dossier_dest: Path = Path("data/raw")) -> Path:
    # On crée un sous-dossier (défault: 'data/raw') pour stocker le CSV brut
    dossier_dest.mkdir(parents=True, exist_ok=True)
    chemin_csv = dossier_dest / f"FR_E2_{date_cible}.csv"

    # Téléchargement du CSV
    url = create_api_url(date_cible)
    print(f"Récupération de {url}...")

    response = fetch_data_from_api(url)
    chemin_csv.write_bytes(response)
    print(f"CSV sauvegardé sous : {chemin_csv}")

    return chemin_csv


@task(description="Convertit le CSV en Parquet avec DuckDB")
def convertir_vers_parquet(
    date_cible: date,
    chemin_source_csv: Path = Path("data/raw"),
    chemin_dest_parquet: Path = Path("data/parquet"),
) -> Path:
    chemin_dest_parquet.mkdir(parents=True, exist_ok=True)
    chemin_parquet = chemin_dest_parquet / f"FR_E2_{date_cible}.parquet"

    source_str = chemin_source_csv.as_posix()
    dest_str = chemin_parquet.as_posix()

    print("Conversion en Parquet optimisé...")
    with duckdb.connect() as con:
        con.sql(f"""
            COPY (SELECT * FROM read_csv_auto('{source_str}'))
            TO '{dest_str}' (FORMAT PARQUET);
        """)

    print(f"Parquet sauvegardé sous : {chemin_parquet}")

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
