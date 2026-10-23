import streamlit as st
import duckdb
import pandas as pd

con = duckdb.connect("analytics.duckdb", read_only=True)

# --- 1. Configuration de la page ---
st.set_page_config(
    page_title="Qualité de l'Air - INERIS",
    page_icon="🌬️",
    layout="wide"
)

st.title("🌬️ Tableau de bord - Qualité de l'Air")
st.markdown("Données quotidiennes issues des capteurs de l'INERIS (LCSQA)")

# --- 2. Chargement des données (avec Cache) ---
# Le cache évite de requêter DuckDB à chaque fois que l'utilisateur clique sur un filtre
@st.cache_data(ttl=3600)
def charger_donnees():
    try:
        # En mode read_only pour ne pas bloquer les écritures du pipeline Prefect
        # (Chemin relatif: on suppose que l'app est lancée depuis la racine du projet)
        con = duckdb.connect("analytics.duckdb", read_only=True)

        # print(con.sql("SHOW ALL TABLES").df())
        # print(con.sql("SELECT table_name FROM information_schema.tables").df())

        df = con.sql("SELECT * FROM mart_daily_pollution").df()
        con.close()
        
        # S'assurer que la colonne date est bien au format datetime Pandas
        df['date_mesure'] = pd.to_datetime(df['date_mesure'])
        return df
    except Exception as e:
        st.error(f"Erreur de connexion à la base : {e}")
        return pd.DataFrame()

df = charger_donnees()

if df.empty:
    st.warning("Aucune donnée n'a été trouvée. As-tu bien exécuté le pipeline dbt ?")
    st.stop()

st.write(df)  # Affiche un résumé des données pour le débogage