import pytest


@pytest.fixture
def sample_air_quality_payload():
    return [
        {
            "station_id": "PARIS_01",
            "timestamp": "2026-10-28T08:00:00Z",
            "pollutant": "PM2.5",
            "value": 14.2,
            "unit": "µg/m³",
        },
        {
            "station_id": "PARIS_02",
            "timestamp": "2026-10-28T08:00:00Z",
            "pollutant": "NO2",
            "value": 28.5,
            "unit": "µg/m³",
        },
    ]
