import os

import psycopg
from psycopg.types.json import Jsonb

from batch.stations import STATIONS


def connect():
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "meteodb"),
        user=os.getenv("POSTGRES_USER", "meteo"),
        password=os.getenv("POSTGRES_PASSWORD", "change_me"),
    )


def upsert_stations(conn):
    sql = """
        INSERT INTO stations (station_id, name, latitude, longitude)
        VALUES (%(station_id)s, %(name)s, %(latitude)s, %(longitude)s)
        ON CONFLICT (station_id) DO UPDATE SET
            name = EXCLUDED.name,
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude
    """
    with conn.cursor() as cur:
        cur.executemany(sql, STATIONS)
    conn.commit()


def get_last_dates(conn):
    last_dates = {}
    with conn.cursor() as cur:
        cur.execute("SELECT station_id, MAX(day) FROM weather_daily GROUP BY station_id")
        for station_id, max_day in cur.fetchall():
            if max_day is not None:
                last_dates[station_id] = max_day
    return last_dates


def load_daily(conn, rows):
    if not rows:
        return 0
    sql = """
        INSERT INTO weather_daily (
            station_id, day, temp_min, temp_max, temp_mean,
            rain, snow, wind_speed, wind_dir,
            sunrise, sunset, daylight, sunshine, night
        )
        VALUES (
            %(station_id)s, %(day)s, %(temp_min)s, %(temp_max)s, %(temp_mean)s,
            %(rain)s, %(snow)s, %(wind_speed)s, %(wind_dir)s,
            %(sunrise)s, %(sunset)s, %(daylight)s, %(sunshine)s, %(night)s
        )
        ON CONFLICT (station_id, day) DO UPDATE SET
            temp_min = EXCLUDED.temp_min,
            temp_max = EXCLUDED.temp_max,
            temp_mean = EXCLUDED.temp_mean,
            rain = EXCLUDED.rain,
            snow = EXCLUDED.snow,
            wind_speed = EXCLUDED.wind_speed,
            wind_dir = EXCLUDED.wind_dir,
            sunrise = EXCLUDED.sunrise,
            sunset = EXCLUDED.sunset,
            daylight = EXCLUDED.daylight,
            sunshine = EXCLUDED.sunshine,
            night = EXCLUDED.night,
            updated_at = now()
    """
    with conn.cursor() as cur:
        cur.executemany(sql, rows)
    conn.commit()
    return len(rows)


def load_rejects(conn, rejects):
    if not rejects:
        return 0
    sql = """
        INSERT INTO weather_rejects (source, station_id, raw_date, reason, payload)
        VALUES (%s, %s, %s, %s, %s)
    """
    data = []
    for src, sid, rdate, reason, payload in rejects:
        data.append((src, sid, rdate, reason, Jsonb(payload)))
    with conn.cursor() as cur:
        cur.executemany(sql, data)
    conn.commit()
    return len(data)
