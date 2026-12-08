CREATE TABLE IF NOT EXISTS stations (
    station_id TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    latitude   DOUBLE PRECISION NOT NULL,
    longitude  DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS weather_daily (
    station_id  TEXT NOT NULL REFERENCES stations(station_id),
    day         DATE NOT NULL,
    temp_min    DOUBLE PRECISION NOT NULL,
    temp_max    DOUBLE PRECISION NOT NULL,
    temp_mean   DOUBLE PRECISION NOT NULL,
    rain        DOUBLE PRECISION NOT NULL CHECK (rain >= 0),
    snow        DOUBLE PRECISION NOT NULL CHECK (snow >= 0),
    wind_speed  DOUBLE PRECISION NOT NULL CHECK (wind_speed >= 0),
    wind_dir    DOUBLE PRECISION,
    sunrise     TIMESTAMPTZ NOT NULL,
    sunset      TIMESTAMPTZ NOT NULL,
    daylight    DOUBLE PRECISION NOT NULL CHECK (daylight >= 0),
    sunshine    DOUBLE PRECISION NOT NULL CHECK (sunshine >= 0),
    night       DOUBLE PRECISION NOT NULL CHECK (night >= 0),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (station_id, day)
);

CREATE INDEX IF NOT EXISTS idx_weather_daily_day ON weather_daily (day DESC);

CREATE TABLE IF NOT EXISTS weather_rejects (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source      TEXT NOT NULL,
    station_id  TEXT,
    raw_date    TEXT,
    reason      TEXT NOT NULL,
    payload     JSONB NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
