import json

import pytest
from requests.exceptions import HTTPError

from pipelines.extract import fetch_data_from_api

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
