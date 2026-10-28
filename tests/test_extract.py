import json

from pipelines.extract import fetch_data_from_api


def test_fetch_air_quality_success(requests_mock, sample_air_quality_payload):
    # Mock the API response
    api_url = "https://api.air-quality.example.com/v1/measurements"

    requests_mock.get(api_url, json=sample_air_quality_payload, status_code=200)

    raw_response = fetch_data_from_api(api_url)

    results = json.loads(raw_response.decode("utf-8"))

    print(results)

    assert len(results) == 2
    assert results[0]["station_id"] == "PARIS_01"
    assert results[1]["pollutant"] == "NO2"
