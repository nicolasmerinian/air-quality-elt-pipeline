import csv
import json
from datetime import date
from pathlib import Path

import pytest
from requests.exceptions import HTTPError

from pipelines.extract import convertir_vers_parquet, fetch_data_from_api

API_URL = "https://api.air-quality.example.com/v1/measurements"


def test_fetch_air_quality_success(requests_mock, sample_air_quality_payload):
    requests_mock.get(API_URL, json=sample_air_quality_payload, status_code=200)

    raw_response = fetch_data_from_api(API_URL)

    results = json.loads(raw_response.decode("utf-8"))

    print(results)

    assert len(results) == 2
    assert results[0]["station_id"] == "PARIS_01"
    assert results[1]["pollutant"] == "NO2"


def test_fetch_air_quality_failure(requests_mock):
    # Mock the API response with a 404 error
    requests_mock.get(API_URL, status_code=404)

    with pytest.raises(HTTPError):
        fetch_data_from_api(API_URL)


def test_fetch_air_quality_empty_response(requests_mock):
    requests_mock.get(API_URL, json=[], status_code=200)

    raw_response = fetch_data_from_api(API_URL)

    results = json.loads(raw_response.decode("utf-8"))

    assert len(results) == 0


def test_fetch_air_quality_error(requests_mock):
    requests_mock.get(API_URL, status_code=500)

    with pytest.raises(HTTPError):
        fetch_data_from_api(API_URL)


def test_save_raw_to_parquet_success(tmp_path: Path, sample_air_quality_payload):
    # Let's try to follow the Arrange, Act, Assert pattern for clarity

    # Arrange : Définition des chemins et création du CSV source
    date_test = date(2026, 10, 28)
    dossier_raw = tmp_path / "raw"
    dossier_raw.mkdir(parents=True, exist_ok=True)
    fichier_csv = dossier_raw / f"FR_E2_{date_test}.csv"
    dossier_parquet = tmp_path / "parquet"

    # Création d'un CSV temporaire pour le test
    with Path(fichier_csv).open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=sample_air_quality_payload[0].keys())
        writer.writeheader()
        writer.writerows(sample_air_quality_payload)

    # Act : Conversion du CSV en Parquet
    fichier_parquet_cree = convertir_vers_parquet.fn(
        date_cible=date_test,
        chemin_source_csv=fichier_csv,
        chemin_dest_parquet=dossier_parquet,
    )

    # Assert : Vérification que le fichier Parquet a été créé
    assert fichier_parquet_cree.exists()
    assert fichier_parquet_cree.name == f"FR_E2_{date_test}.parquet"
    assert fichier_parquet_cree.parent == dossier_parquet
    assert (
        fichier_parquet_cree.stat().st_size > 0
    )  # Vérifie que le fichier n'est pas vide

    # Vérification du contenu du Parquet avec DuckDB
    import duckdb

    with duckdb.connect() as con:
        resultat = con.sql(
            f"SELECT * FROM read_parquet('{fichier_parquet_cree.as_posix()}')"
        ).fetchall()

    assert len(resultat) == 2
    assert resultat[0][0] == "PARIS_01"
    assert resultat[0][2] == "PM2.5"
    assert resultat[0][3] == 14.2
    assert resultat[1][0] == "PARIS_02"
    assert resultat[1][2] == "NO2"
    assert resultat[1][3] == 28.5
    #     {
    #         "station_id": "PARIS_01",
    #         "timestamp": "2026-10-28T08:00:00Z",
    #         "pollutant": "PM2.5",
    #         "value": 14.2,
    #         "unit": "µg/m³",
    #     },
    #     {
    #         "station_id": "PARIS_02",
    #         "timestamp": "2026-10-28T08:00:00Z",
    #         "pollutant": "NO2",
    #         "value": 28.5,
    #         "unit": "µg/m³",
    #     },
    # ]
