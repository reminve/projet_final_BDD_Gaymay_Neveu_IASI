from datetime import date, datetime, timezone

from batch.stations import STATION_IDS

REQUIRED = (
    "time", "sunrise", "sunset", "rain_sum", "snowfall_sum",
    "temperature_2m_max", "temperature_2m_min", "temperature_2m_mean",
    "wind_speed_10m_max", "daylight_duration", "sunshine_duration",
)

EXPECTED_UNITS = {
    "temperature_2m_min": "°C",
    "temperature_2m_max": "°C",
    "temperature_2m_mean": "°C",
    "rain_sum": "mm",
    "snowfall_sum": "cm",
    "wind_speed_10m_max": "km/h",
    "daylight_duration": "s",
    "sunshine_duration": "s",
}


def to_utc_iso(value):
    dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def check_units(units):
    for field, expected in EXPECTED_UNITS.items():
        actual = units.get(field)
        if actual and actual != expected:
            return field
    return None


def build_day_row(daily, index, station_id):
    row = {"station_id": station_id}
    for key, values in daily.items():
        if isinstance(values, list) and index < len(values):
            row[key] = values[index]
    return row


def find_missing_fields(row):
    missing = []
    for field in REQUIRED:
        if row.get(field) is None:
            missing.append(field)
    return missing


def clean_data(raw_records, last_dates=None):
    valid = {}
    rejects = []
    if last_dates is None:
        last_dates = {}

    for rec in raw_records:
        station_id = rec.get("station_id")
        payload = rec.get("payload") or {}
        daily = payload.get("daily") or {}
        units = payload.get("daily_units") or {}
        times = daily.get("time")

        if station_id not in STATION_IDS or not isinstance(times, list):
            rejects.append(("batch", station_id, None, "invalid_payload", rec))
            continue

        bad_unit = check_units(units)
        if bad_unit:
            rejects.append(("batch", station_id, None, f"unexpected_unit:{bad_unit}", rec))
            continue

        last_day = last_dates.get(station_id)

        for i in range(len(times)):
            raw_date = times[i]
            row = build_day_row(daily, i, station_id)

            try:
                day = date.fromisoformat(str(raw_date)[:10])
            except ValueError:
                rejects.append(("batch", station_id, str(raw_date), "invalid_date", row))
                continue

            if last_day and day <= last_day:
                continue

            missing = find_missing_fields(row)
            if missing:
                rejects.append(("batch", station_id, str(raw_date), f"missing:{','.join(missing)}", row))
                continue

            try:
                sunrise = to_utc_iso(row["sunrise"])
                sunset = to_utc_iso(row["sunset"])
                temp_min = float(row["temperature_2m_min"])
                temp_max = float(row["temperature_2m_max"])
                temp_mean = float(row["temperature_2m_mean"])
                rain = float(row["rain_sum"])
                snow = float(row["snowfall_sum"])
                wind_speed = float(row["wind_speed_10m_max"])
                daylight = float(row["daylight_duration"])
                sunshine = float(row["sunshine_duration"])
                if row.get("wind_direction_10m_dominant") is not None:
                    wind_dir = float(row["wind_direction_10m_dominant"])
                else:
                    wind_dir = None
            except (TypeError, ValueError):
                rejects.append(("batch", station_id, str(raw_date), "invalid_type_or_timestamp", row))
                continue

            if min(rain, snow, wind_speed, daylight, sunshine) < 0:
                rejects.append(("batch", station_id, str(raw_date), "negative_value", row))
                continue

            # Cle (station_id, day) : elimine automatiquement les doublons
            valid[(station_id, day)] = {
                "station_id": station_id,
                "day": day,
                "temp_min": round(temp_min, 2),
                "temp_max": round(temp_max, 2),
                "temp_mean": round(temp_mean, 2),
                "rain": round(rain, 2),
                "snow": round(snow, 2),
                "wind_speed": round(wind_speed, 2),
                "wind_dir": round(wind_dir, 1) if wind_dir is not None else None,
                "sunrise": sunrise,
                "sunset": sunset,
                "daylight": round(daylight, 2),
                "sunshine": round(sunshine, 2),
                "night": round(max(0.0, 86400.0 - daylight), 2),
            }

    return list(valid.values()), rejects
