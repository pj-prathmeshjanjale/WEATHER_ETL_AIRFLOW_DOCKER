"""Unit tests for the OpenWeather ETL module."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from include.weather_etl import (
    DEFAULT_CITIES,
    UPSERT_WEATHER_SQL,
    parse_cities,
    sanitize_run_id,
    save_json_file,
    transform_raw_file,
    transform_weather_payload,
    validate_api_key,
    validate_staged_file,
    validate_weather_records,
)


def sample_raw_payload(
    city: str = "London",
    temp: float = 12.345,
    humidity: int = 80,
    pressure: int = 1015,
    wind_speed: float = 4.2,
    dt: int = 1798599600,
) -> dict:
    return {
        "name": city,
        "coord": {"lon": -0.1257, "lat": 51.5085},
        "sys": {"country": "GB"},
        "main": {
            "temp": temp,
            "feels_like": temp - 1.2,
            "humidity": humidity,
            "pressure": pressure,
        },
        "wind": {"speed": wind_speed},
        "weather": [{"main": "Clouds", "description": "overcast clouds"}],
        "dt": dt,
    }


class TestWeatherETL(unittest.TestCase):
    def test_parse_cities_defaults(self) -> None:
        self.assertEqual(parse_cities(None), list(DEFAULT_CITIES))

    def test_parse_cities_trims_and_skips_empty(self) -> None:
        self.assertEqual(
            parse_cities(" London , Mumbai, , Tokyo "),
            ["London", "Mumbai", "Tokyo"],
        )

    def test_parse_cities_rejects_blank(self) -> None:
        with self.assertRaises(ValueError):
            parse_cities(" ,  , ")

    def test_validate_api_key_rejects_missing_and_placeholder(self) -> None:
        for bad_value in (None, "", "   ", "your_openweather_api_key_here"):
            with self.assertRaises(ValueError):
                validate_api_key(bad_value)
        self.assertEqual(validate_api_key(" real_key_123 "), "real_key_123")

    def test_sanitize_run_id(self) -> None:
        raw = "manual__2026-12-30T03:02:29.257062+00:00"
        sanitized = sanitize_run_id(raw)
        self.assertNotIn(":", sanitized)
        self.assertNotIn("+", sanitized)

    def test_transform_weather_payload(self) -> None:
        rec = transform_weather_payload(
            sample_raw_payload(),
            ingested_at="2026-12-30T04:00:00+00:00",
        )
        self.assertEqual(rec["city"], "London")
        self.assertEqual(rec["country"], "GB")
        self.assertEqual(rec["temp_c"], 12.35)
        self.assertEqual(rec["feels_like_c"], 11.15)
        self.assertEqual(rec["humidity"], 80)
        self.assertEqual(rec["pressure_hpa"], 1015)
        self.assertEqual(rec["wind_speed_ms"], 4.2)
        self.assertEqual(rec["weather_main"], "Clouds")
        self.assertEqual(rec["weather_description"], "overcast clouds")
        self.assertTrue(rec["observed_at"].endswith("+00:00"))
        self.assertEqual(rec["ingested_at"], "2026-12-30T04:00:00+00:00")

    def test_validate_weather_records_passes_valid_batch(self) -> None:
        records = [transform_weather_payload(sample_raw_payload("London"))]
        self.assertEqual(len(validate_weather_records(records)), 1)

    def test_validate_weather_records_rejects_empty(self) -> None:
        with self.assertRaises(ValueError):
            validate_weather_records([])

    def test_validate_weather_records_rejects_bad_ranges_and_missing_fields(self) -> None:
        bad = transform_weather_payload(
            sample_raw_payload(temp=99.0, humidity=150, pressure=500, wind_speed=-3.0)
        )
        bad["city"] = ""
        with self.assertRaises(ValueError) as ctx:
            validate_weather_records([bad])
        msg = str(ctx.exception)
        self.assertIn("missing required field 'city'", msg)
        self.assertIn("temp_c", msg)
        self.assertIn("humidity", msg)
        self.assertIn("pressure_hpa", msg)
        self.assertIn("wind_speed_ms", msg)

    def test_raw_to_staged_to_validate_round_trip(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            raw_path = Path(tmpdir) / "raw" / "weather_test.json"
            staged_dir = Path(tmpdir) / "staged"
            save_json_file(
                [sample_raw_payload("London"), sample_raw_payload("Tokyo", temp=8.5)],
                str(raw_path),
            )
            staged_path = transform_raw_file(str(raw_path), staged_dir=str(staged_dir))
            validated_path = validate_staged_file(staged_path)

            loaded = json.loads(Path(validated_path).read_text(encoding="utf-8"))
            self.assertEqual([r["city"] for r in loaded], ["London", "Tokyo"])

    def test_upsert_sql_is_idempotent(self) -> None:
        self.assertIn("ON CONFLICT (city, observed_at) DO UPDATE SET", UPSERT_WEATHER_SQL)


if __name__ == "__main__":
    unittest.main()
