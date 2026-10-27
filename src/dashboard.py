import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

con = duckdb.connect("analytics.duckdb", read_only=True)


# --- Configuration de la page ---
st.set_page_config(page_title="Qualité de l'Air - INERIS", page_icon="🌬️", layout="wide")

st.title("🌬️ Qualité de l'Air")
st.markdown("Données quotidiennes issues des capteurs de l'INERIS (LCSQA)")

st.divider()


# --- Chargement des données (avec Cache) ---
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
        df["date_mesure"] = pd.to_datetime(df["date_mesure"])
        return df
    except Exception as e:
        st.error(f"Erreur de connexion à la base : {e}")
        return pd.DataFrame()


df = charger_donnees()

if df.empty:
    st.warning("Aucune donnée n'a été trouvée. As-tu bien exécuté le pipeline dbt ?")
    st.stop()

# Affiche un résumé des données pour le débogage
# st.write(df)

# --- Sidebar ---
st.sidebar.header("Filtres")

liste_polluants = df["polluant"].dropna().unique().tolist()
# polluant_selectionne = liste_polluants[0] # On sélectionne le premier polluant par défaut

liste_influences = df["type_influence"].dropna().unique().tolist()
# influence_selectionnee = liste_influences[0] # On sélectionne le premier type d'influence par défaut

polluant_selectionne = st.sidebar.selectbox(
    "Sélectionner un polluant:", sorted(liste_polluants)
)
influence_selectionnee = st.sidebar.multiselect(
    "Sélectionner un type d'influence:",
    sorted(liste_influences),
    default=liste_influences,
)

df_filtre = df[
    (df["polluant"] == polluant_selectionne)
    & (df["type_influence"].isin(influence_selectionnee))
]

# --- Affichage des métriques globales ---
concentration_moyenne_globale = df_filtre["concentration_moyenne"].mean()
concentration_maximale_globale = df_filtre["concentration_max"].max()
nb_stations = df_filtre["code_site"].nunique()
unite = df_filtre["unite_mesure"].iloc[0] if not df_filtre.empty else "µg/m³"

col1, col2, col3 = st.columns(3)
with col1:
    st.metric(
        "Concentration moyenne globale du polluant sélectionné",
        f"{concentration_moyenne_globale:.2f} {unite}",
    )

with col2:
    st.metric(
        "Concentration maximale globale du polluant sélectionné",
        f"{concentration_maximale_globale:.2f} {unite}",
    )

with col3:
    st.metric("Nombre de stations de mesure actives", f"{nb_stations}")

st.divider()

# --- Graphiques ---
graph1, graph2 = st.columns(2)
# Graphique 1: Évolution de la concentration moyenne par date
with graph1:
    st.markdown(
        f"**Évolution de la concentration moyenne de {polluant_selectionne} par date**"
    )
    df_trend = (
        df_filtre.groupby(["date_mesure", "type_influence"])["concentration_moyenne"]
        .mean()
        .reset_index()
    )
    fig1 = px.line(
        df_trend,
        x="date_mesure",
        y="concentration_moyenne",
        color="type_influence",
        markers=True,
        labels={
            "date_mesure": "Date",
            "concentration_moyenne": f"Concentration moyenne ({unite})",
        },
    )
    st.plotly_chart(fig1)

with graph2:
    st.markdown("**Top 10 des stations avec la concentration moyenne la plus élevée**")
    # Regrouper par station sur la période filtrée
    df_top10 = (
        df_filtre.groupby(["nom_site", "nom_zas"])["concentration_moyenne"]
        .mean()
        .reset_index()
    )
    df_top10 = df_top10.sort_values(by="concentration_moyenne", ascending=False).head(
        10
    )

    fig_bar = px.bar(
        df_top10,
        x="concentration_moyenne",
        y="nom_site",
        orientation="h",
        color="concentration_moyenne",
        color_continuous_scale="Reds",
        labels={
            "concentration_moyenne": f"Concentration ({unite})",
            "nom_site": "Station",
        },
    )
    fig_bar.update_layout(yaxis={"categoryorder": "total ascending"})
    st.plotly_chart(fig_bar, width=True)
