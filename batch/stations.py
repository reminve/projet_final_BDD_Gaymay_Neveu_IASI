STATIONS = [
    {"station_id": "paris", "name": "Paris", "latitude": 48.8566, "longitude": 2.3522},
    {"station_id": "lille", "name": "Lille", "latitude": 50.6339, "longitude": 3.0551},
    {"station_id": "clermont_ferrand", "name": "Clermont-Ferrand", "latitude": 45.7797, "longitude": 3.0868},
    {"station_id": "marseille", "name": "Marseille", "latitude": 43.2970, "longitude": 5.3811},
    {"station_id": "brest", "name": "Brest", "latitude": 48.3903, "longitude": -4.4863},
    {"station_id": "strasbourg", "name": "Strasbourg", "latitude": 48.5839, "longitude": 7.7455},
    {"station_id": "toulouse", "name": "Toulouse", "latitude": 43.6043, "longitude": 1.4437},
]

STATION_IDS = {s["station_id"] for s in STATIONS}

DAILY_VARS = [
    "sunrise",
    "sunset",
    "rain_sum",
    "snowfall_sum",
    "temperature_2m_max",
    "temperature_2m_min",
    "temperature_2m_mean",
    "wind_direction_10m_dominant",
    "wind_speed_10m_max",
    "daylight_duration",
    "sunshine_duration",
]
