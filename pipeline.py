import os
import subprocess
from datetime import date, timedelta
from pathlib import Path

import duckdb
import requests
from prefect import flow, task


@task(
    retries=3, 
    retry_delay_seconds=10, 
    description="Télécharge le CSV brut depuis data.gouv"
)
def telecharger_csv(date_cible: date) -> str:
    # --- 1. Paramétrage dynamique de la date ---
    # On prend la date d'hier (J-1) car le fichier du jour même n'est peut-être 
    # pas encore déposé ou complet sur le serveur de l'INERIS.
    annee = date_cible.year
    nom_csv = f"FR_E2_{date_cible}.csv"
    url = f"https://files.data.gouv.fr/ineris/lcsqa/concentrations-de-polluants-atmospheriques-reglementes/temps-reel/{annee}/{nom_csv}"

    # --- 2. Préparation des dossiers ---
    # On crée un sous-dossier 'data/raw' pour stocker le CSV brut
    os.makedirs("data/raw", exist_ok=True)
    chemin_csv = f"data/raw/{nom_csv}"

    # --- 3. Téléchargement du CSV ---
    print(f"Récupération de {url}...")
    reponse = requests.get(url, timeout=30)
    reponse.raise_for_status()
    
    with open(chemin_csv, "wb") as f:
        f.write(reponse.content)
    print(f"CSV sauvegardé sous : {chemin_csv}")
        
    return chemin_csv

@task(description="Convertit le CSV en Parquet avec DuckDB")
def convertir_vers_parquet(chemin_csv: str, date_cible: date) -> str:
    os.makedirs("data/parquet", exist_ok=True)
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
    dossier_transform = Path(__file__).parent / "transform"
    print("Lancement de dbt build (modèles + tests)...")

    # check=True lève une exception si un test ou un modèle échoue,
    # ce qui permet à Prefect de marquer la tâche comme FAILED.
    subprocess.run(
        ["dbt", "build", "--profiles-dir", "."],
        cwd=dossier_transform,
        check=True,
    )
    print("Modèles et tests dbt validés.")

@flow(
    name="Pipeline ELT Qualité Air", 
    description="Pipeline ELT quotidien: Ingestion  des CSV, conversion en Parquet, transformation et validation des données de qualité de l'air INERIS.",
    log_prints=True
)
def flow_elt_air(date_voulue: str | None = None):
    # Gestion dynamique de la date (J-1 par défaut ou date imposée au format YYYY-MM-DD)
    if date_voulue:
        date_cible = date.fromisoformat(date_voulue)
    else:
        date_cible = date.today() - timedelta(days=1)
        
    print(f"Début de l'ingestion pour le {date_cible}")
    
    # Ingestion
    fichier_csv = telecharger_csv(date_cible)
    fichier_parquet = convertir_vers_parquet(fichier_csv, date_cible)

    # Transformations & Qualité
    executer_dbt()
    
    # Vérification rapide
    con = duckdb.connect(database=":memory:")
    # total = con.sql("SELECT COUNT(*) FROM 'data/parquet/*.parquet'").fetchone()[0]
    total = con.execute("SELECT COUNT(*) FROM 'data/parquet/*.parquet'").fetchone()[0]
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
        description="Pipeline ELT quotidien: Ingestion  des CSV, conversion en Parquet, transformation et validation des données de qualité de l'air INERIS.",
    )