# tests/conftest.py
from pathlib import Path

import pytest
from prefect.testing.utilities import prefect_test_harness


@pytest.fixture(scope="session", autouse=True)
def prefect_harness():
    """Isole Prefect dans une base temporaire en mémoire pour toute la session."""
    with prefect_test_harness():
        yield


@pytest.fixture
def test_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Crée l'arborescence temporaire et injecte les variables d'environnement."""
    test_db_path = tmp_path / "test_analytics.duckdb"
    test_data_dir = tmp_path / "data"
    test_parquet_dir = test_data_dir / "parquet"
    test_raw_dir = test_data_dir / "raw"

    test_parquet_dir.mkdir(parents=True)
    test_raw_dir.mkdir(parents=True)

    # Conversion en .as_posix() pour éviter les problèmes d'échappement sous Windows
    monkeypatch.setenv("DUCKDB_PATH", test_db_path.as_posix())
    monkeypatch.setenv("RAW_DIR", test_raw_dir.as_posix())
    monkeypatch.setenv("PARQUET_DIR", test_parquet_dir.as_posix())

    return {
        "db_path": test_db_path,
        "parquet_dir": test_parquet_dir,
        "raw_dir": test_raw_dir,
    }


@pytest.fixture
def sample_air_quality_csv() -> bytes:
    fixture_path = Path(__file__).parent / "fixtures" / "sample_air_quality.csv"
    return fixture_path.read_bytes()
