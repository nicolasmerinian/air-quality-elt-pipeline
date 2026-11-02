from datetime import date
from pathlib import Path

import duckdb
import pytest
from requests.exceptions import HTTPError

from pipelines.extract import (
    convertir_vers_parquet,
    create_api_url,
    fetch_data_from_api,
    telecharger_csv,
)

FAKE_URL = "https://api.air-quality.example.com/v1/measurements.csv"


# Test de la construction de l'URL INERIS
def test_create_api_url():
    target_date = date(2026, 10, 28)
    expected_url = (
        "https://files.data.gouv.fr/ineris/lcsqa/"
        "concentrations-de-polluants-atmospheriques-reglementes/temps-reel/"
        "2026/FR_E2_2026-10-28.csv"
    )
    assert create_api_url(target_date) == expected_url


# Tests de la fonction HTTP fetch_data_from_api
def test_fetch_data_from_api_success(requests_mock, sample_air_quality_csv):
    requests_mock.get(FAKE_URL, content=sample_air_quality_csv, status_code=200)

    raw_response = fetch_data_from_api(FAKE_URL)

    assert raw_response == sample_air_quality_csv
    assert len(raw_response) > 0


@pytest.mark.parametrize("status_code", [404, 500])
def test_fetch_data_from_api_errors(requests_mock, status_code):
    requests_mock.get(FAKE_URL, status_code=status_code)

    with pytest.raises(HTTPError):
        fetch_data_from_api(FAKE_URL)


# Test unitaire de la tâche Prefect telecharger_csv
def test_telecharger_csv_success(tmp_path: Path, requests_mock, sample_air_quality_csv):
    date_test = date(2026, 10, 28)
    api_url = create_api_url(date_test)

    requests_mock.get(api_url, content=sample_air_quality_csv, status_code=200)

    # Exécution directe de la fonction sous-jacente sans orchestration lourde (.fn)
    fichier_telecharge = telecharger_csv.fn(date_cible=date_test, dossier_dest=tmp_path)

    assert fichier_telecharge.exists()
    assert fichier_telecharge.name == f"FR_E2_{date_test}.csv"
    assert fichier_telecharge.read_bytes() == sample_air_quality_csv


# Test unitaire de la conversion DuckDB CSV -> Parquet
def test_convertir_vers_parquet_success(tmp_path: Path, sample_air_quality_csv):
    # Arrange : Définition des chemins et création du CSV source
    date_test = date(2026, 10, 28)
    dossier_raw = tmp_path / "raw"
    dossier_parquet = tmp_path / "parquet"
    dossier_raw.mkdir(parents=True)

    fichier_csv = dossier_raw / f"FR_E2_{date_test}.csv"
    fichier_csv.write_bytes(sample_air_quality_csv)

    # Act : Conversion du CSV en Parquet
    fichier_parquet_cree = convertir_vers_parquet.fn(
        date_cible=date_test,
        chemin_source_csv=fichier_csv,
        chemin_dest_parquet=dossier_parquet,
    )

    # Assert : Vérification que le fichier Parquet a été créé
    assert fichier_parquet_cree.exists()
    assert fichier_parquet_cree.name == f"FR_E2_{date_test}.parquet"
    assert fichier_parquet_cree.stat().st_size > 0

    # Validation du schéma et du contenu avec DuckDB
    with duckdb.connect() as con:
        donnees = con.sql(
            f"SELECT * FROM read_parquet('{fichier_parquet_cree.as_posix()}')"
        ).fetchall()

    assert len(donnees) == 2
    # Vérification des polluants insérés
    polluants = [ligne[8] for ligne in donnees]  # 9e colonne : Polluant
    assert "NO2" in polluants
    assert "PM2.5" in polluants
