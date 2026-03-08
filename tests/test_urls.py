from src.ingestion.download_tlc import BASE_URL, TRIP_TEMPLATE, ZONES_URL

def test_urls_look_reasonable():
    assert BASE_URL.startswith("https://")
    assert "cloudfront.net" in BASE_URL
    assert "yellow_tripdata_" in TRIP_TEMPLATE
    assert ZONES_URL.endswith("taxi_zone_lookup.csv")
