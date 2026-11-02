import os
from datetime import date, timedelta
from pathlib import Path

import duckdb
from prefect import flow

from pipelines.extract import convertir_vers_parquet, executer_dbt, telecharger_csv


@flow(
    name="Pipeline ELT Qualité Air",
    description=(
        "Pipeline ELT quotidien: Ingestion  des CSV, "
        "conversion en Parquet, "
        "transformation et validation des données de qualité de l'air INERIS."
    ),
    log_prints=True,
)
def flow_elt_air(date_voulue: str | None = None):
    # Gestion dynamique de la date (J-1 par défaut ou date imposée au format YYYY-MM-DD)
    if date_voulue:
        date_cible = date.fromisoformat(date_voulue)
    else:
        # On prend la date d'hier (J-1) car le fichier du jour même n'est peut-être
        # pas encore déposé ou complet sur le serveur de l'INERIS.
        date_cible = date.today() - timedelta(days=1)

    print(f"Début de l'ingestion pour le {date_cible}")

    # Ingestion
    fichier_csv = telecharger_csv(date_cible)
    fichier_parquet = convertir_vers_parquet(
        date_cible=date_cible, chemin_source_csv=fichier_csv
    )

    # Transformations & Qualité
    executer_dbt()

    # Vérification rapide
    con = duckdb.connect(database=":memory:")
    parquet_pattern = Path(os.getenv("PARQUET_DIR", "data/parquet")).as_posix()
    total = con.execute(
        f"SELECT COUNT(*) FROM '{parquet_pattern}/*.parquet'"
    ).fetchone()[0]
    con.close()

    print(f"Ingestion terminée. Fichier généré : {fichier_parquet}")
    print(f"Volume total dans data/parquet : {total} lignes.")


if __name__ == "__main__":
    # .serve() enregistre le déploiement et écoute les déclenchements
    flow_elt_air.serve(
        name="ingestion-quotidienne-air",
        cron="0 6 * * *",  # Exécute tous les jours à 6h du matin (UTC)
        # interval=300,
        # interval=timedelta(minutes=5),
        tags=["ineris", "qualite-air"],
        description=(
            "Pipeline ELT quotidien: Ingestion  des CSV, "
            "conversion en Parquet, "
            "transformation et validation des données de qualité de l'air INERIS."
        ),
    )
