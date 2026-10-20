import os
import requests
import duckdb
from datetime import date, timedelta

# --- 1. Paramétrage dynamique de la date ---
# On prend la date d'hier (J-1) car le fichier du jour même n'est peut-être 
# pas encore déposé ou complet sur le serveur de l'INERIS.
date_cible = date.today() - timedelta(days=1)
annee = date_cible.year
nom_fichier = f"FR_E2_{date_cible}.csv"
url = f"https://files.data.gouv.fr/ineris/lcsqa/concentrations-de-polluants-atmospheriques-reglementes/temps-reel/{annee}/{nom_fichier}"

# --- 2. Préparation des dossiers ---
# On crée un sous-dossier 'data/raw' pour stocker le CSV brut
os.makedirs("data/raw", exist_ok=True)
chemin_csv = f"data/raw/{nom_fichier}"

# --- 3. Téléchargement du CSV (Le "E" de ELT) ---
print(f"📡 Téléchargement depuis : {url}...")
reponse = requests.get(url)
reponse.raise_for_status() # Stoppe le script et lève une erreur si le fichier n'existe pas (Erreur 404)

with open(chemin_csv, "wb") as f:
    f.write(reponse.content)
print(f"✅ Fichier téléchargé et sauvegardé sous : {chemin_csv}")

# --- 4. Chargement dans DuckDB (Le "L" de ELT) ---
print("🦆 Chargement des données dans DuckDB...")

# Connexion à DuckDB. Si le fichier 'ineris.duckdb' n'existe pas, il le crée.
con = duckdb.connect("ineris.duckdb")

# On demande à DuckDB de lire le CSV et de créer une table 'raw_air_quality'.
# "CREATE OR REPLACE" permet de relancer le script à l'infini pour tester, 
# sans que cela ne génère d'erreur si la table existe déjà.
con.sql(f"""
    CREATE OR REPLACE TABLE raw_air_quality AS 
    SELECT * FROM read_csv_auto('{chemin_csv}');
""")

# Petit test pour vérifier que les données sont bien là
nb_lignes = con.sql("SELECT COUNT(*) FROM raw_air_quality").fetchone()[0]
print(f"🎉 Succès ! La table 'raw_air_quality' contient maintenant {nb_lignes} lignes.")

con.close()