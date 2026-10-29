# Test de la base DuckDB, à lancer si le streamlit n'affiche pas de données
from pathlib import Path

import duckdb

db_path = Path("analytics.duckdb")
print(f"Base trouvée à la racine : {db_path.exists()}")

con = duckdb.connect(str(db_path), read_only=True)

# 1. Vérification des types d'objets
print("\nTypes des objets dans DuckDB :")
print(
    con.sql(
        "SELECT table_name, table_type "
        "FROM information_schema.tables WHERE table_schema = 'main'"
    ).df()
)

# 2. Comptage des lignes avec fetchall()
print("\nNombre de lignes :")
print(
    "stg_air_quality     :",
    con.sql("SELECT count(*) FROM stg_air_quality").fetchall()[0][0],
)
print(
    "silver_air_quality  :",
    con.sql("SELECT count(*) FROM silver_air_quality").fetchall()[0][0],
)
print(
    "mart_daily_pollution:",
    con.sql("SELECT count(*) FROM mart_daily_pollution").fetchall()[0][0],
)

con.close()
