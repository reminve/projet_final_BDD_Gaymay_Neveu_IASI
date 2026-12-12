CREATE TABLE IF NOT EXISTS stations (
    station_id TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    latitude   DOUBLE PRECISION NOT NULL,
    longitude  DOUBLE PRECISION NOT NULL
);

INSERT INTO stations (station_id, name, latitude, longitude) VALUES
    ('paris', 'Paris', 48.8566, 2.3522),
    ('lille', 'Lille', 50.6339, 3.0551),
    ('clermont_ferrand', 'Clermont-Ferrand', 45.7797, 3.0868),
    ('marseille', 'Marseille', 43.2970, 5.3811),
    ('brest', 'Brest', 48.3903, -4.4863),
    ('strasbourg', 'Strasbourg', 48.5839, 7.7455),
    ('toulouse', 'Toulouse', 43.6043, 1.4437)
ON CONFLICT (station_id) DO NOTHING;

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

CREATE TABLE IF NOT EXISTS weather_realtime (
    station_id  TEXT NOT NULL REFERENCES stations(station_id),
    measured_at TIMESTAMPTZ NOT NULL,
    temperature DOUBLE PRECISION NOT NULL CHECK (temperature BETWEEN -90 AND 60),
    humidity    DOUBLE PRECISION NOT NULL CHECK (humidity BETWEEN 0 AND 100),
    wind_speed  DOUBLE PRECISION NOT NULL CHECK (wind_speed >= 0),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (station_id, measured_at)
);

CREATE INDEX IF NOT EXISTS idx_weather_realtime_measured_at ON weather_realtime (measured_at DESC);
