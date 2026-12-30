CREATE SCHEMA IF NOT EXISTS weather_dw;

CREATE TABLE IF NOT EXISTS weather_dw.weather_observations (
    city VARCHAR(100) NOT NULL,
    country VARCHAR(10),
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    temp_c DOUBLE PRECISION NOT NULL,
    feels_like_c DOUBLE PRECISION,
    humidity SMALLINT NOT NULL CHECK (humidity BETWEEN 0 AND 100),
    pressure_hpa INTEGER CHECK (pressure_hpa BETWEEN 800 AND 1100),
    wind_speed_ms DOUBLE PRECISION CHECK (wind_speed_ms >= 0),
    weather_main VARCHAR(50) NOT NULL,
    weather_description VARCHAR(120),
    observed_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (city, observed_at)
);

CREATE INDEX IF NOT EXISTS idx_weather_observations_observed_at
    ON weather_dw.weather_observations (observed_at DESC);

CREATE OR REPLACE VIEW weather_dw.latest_city_weather AS
SELECT DISTINCT ON (city)
    city,
    country,
    latitude,
    longitude,
    temp_c,
    feels_like_c,
    humidity,
    pressure_hpa,
    wind_speed_ms,
    weather_main,
    weather_description,
    observed_at,
    ingested_at
FROM weather_dw.weather_observations
ORDER BY city, observed_at DESC;
