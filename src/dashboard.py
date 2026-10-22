import duckdb
import streamlit as st

con = duckdb.connect("analytics.duckdb", read_only=True)

# --- 1. Configuration de la page ---
st.set_page_config(
    page_title="Qualité de l'Air - INERIS",
    page_icon="🌬️",
    layout="wide"
)

