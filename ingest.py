import os
import requests
import duckdb
from datetime import date, timedelta

# --- 1. Paramétrage dynamique de la date ---
# On prend la date d'hier (J-1) car le fichier du jour même n'est peut-être 
# pas encore déposé ou complet sur le serveur de l'INERIS.
date_cible = date.today() - timedelta(days=1)
annee = date_cible.year

# Noms de fichiers
nom_csv = f"FR_E2_{date_cible}.csv"
nom_parquet = f"FR_E2_{date_cible}.parquet"
url = f"https://files.data.gouv.fr/ineris/lcsqa/concentrations-de-polluants-atmospheriques-reglementes/temps-reel/{annee}/{nom_csv}"

# --- 2. Préparation des dossiers ---
# On crée un sous-dossier 'data/raw' pour stocker le CSV brut
os.makedirs("data/raw", exist_ok=True)
os.makedirs("data/parquet", exist_ok=True) # Nouveau : le dossier Data Lake

chemin_csv = f"data/raw/{nom_csv}"
chemin_parquet = f"data/parquet/{nom_parquet}"

# --- 3. Téléchargement du CSV ---
print(f"📡 Téléchargement du CSV depuis : {url}...")
reponse = requests.get(url)
reponse.raise_for_status()

with open(chemin_csv, "wb") as f:
    f.write(reponse.content)
print(f"✅ CSV sauvegardé sous : {chemin_csv}")

# --- 4. Conversion en Parquet avec DuckDB ---
print("🦆 Conversion en Parquet optimisé...")

# On utilise une base en mémoire temporaire
con = duckdb.connect(database=':memory:')

# On demande à DuckDB de lire le CSV et de l'exporter directement en Parquet
con.sql(f"""
    COPY (SELECT * FROM read_csv_auto('{chemin_csv}')) 
    TO '{chemin_parquet}' (FORMAT PARQUET);
""")
print(f"✅ Fichier Parquet créé sous : {chemin_parquet}")

# Suppression du CSV brut ici pour gagner de la place
os.remove(chemin_csv)

# --- 5. Vérification du Data Lake ---
# On interroge directement le dossier contenant tous les potentiels fichiers Parquet
nb_lignes = con.sql("SELECT COUNT(*) FROM 'data/parquet/*.parquet'").fetchone()[0]
print(f"🎉 Succès ! Le dossier 'data/parquet' contient un total de {nb_lignes} lignes.")

con.close()