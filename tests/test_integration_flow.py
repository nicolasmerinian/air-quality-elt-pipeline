from datetime import date

import duckdb
import requests_mock

from pipelines.extract import create_api_url
from pipelines.flows import flow_elt_air


def test_full_pipeline_run(test_environment, sample_air_quality_csv):
    """Vérifie l'exécution complète : API → CSV → Parquet → dbt → DuckDB."""
    db_path = test_environment["db_path"]
    parquet_dir = test_environment["parquet_dir"]
    raw_dir = test_environment["raw_dir"]

    test_date_str = "2026-10-28"
    target_date = date.fromisoformat(test_date_str)
    expected_url = create_api_url(target_date)

    # Mock de l'appel HTTP avec le contenu CSV partagé
    with requests_mock.Mocker(real_http=False) as m:
        m.get(expected_url, content=sample_air_quality_csv, status_code=200)

        # Exécution du Flow Prefect
        # (inclut déjà telecharger_csv, convertir_vers_parquet, executer_dbt)
        flow_state = flow_elt_air(date_voulue=test_date_str, return_state=True)
        assert flow_state.is_completed(), (
            f"Le flow Prefect a échoué : {flow_state.message}"
        )

    # Vérification des fichiers intermédiaires dans le dossier temporaire
    assert (raw_dir / f"FR_E2_{test_date_str}.csv").exists(), (
        "Le CSV brut n'a pas été sauvegardé."
    )
    parquet_files = list(parquet_dir.glob("*.parquet"))
    assert len(parquet_files) > 0, "Aucun fichier Parquet n'a été produit."

    # Vérification du résultat final dans DuckDB (alimenté par executer_dbt())
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        mart_data = con.execute("SELECT * FROM mart_daily_pollution").fetchall()
        assert len(mart_data) > 0, "La table mart_daily_pollution est vide."

        # Règle métier : pas de concentration négative
        negative_values = con.execute(
            "SELECT COUNT(*) FROM mart_daily_pollution WHERE concentration_moyenne < 0"
        ).fetchone()[0]
        assert negative_values == 0, (
            "Des concentrations négatives sont présentes dans le mart."
        )
    finally:
        con.close()
