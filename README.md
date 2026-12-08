# Projet final BDD

- **Binôme** : Rémi NEVEU & Matthieu GAYMAY


## Cadrage

### 1. API

API Choisie : [Open-Meteo](https://open-meteo.com/en/docs)
- **URLs** :
  - Historique : `https://archive-api.open-meteo.com/v1/archive`
  - Temps réel : `https://api.open-meteo.com/v1/forecast`


- **Historique des données (30 jours du 06/11/2026 au 06/12/2026)** :
  - [Open-Meteo - Historique des données (Paris)](https://archive-api.open-meteo.com/v1/archive?latitude=48.8566&longitude=2.3522&start_date=2026-11-06&end_date=2026-12-06&daily=sunrise,sunset,rain_sum,snowfall_sum,temperature_2m_max,temperature_2m_min,temperature_2m_mean,wind_direction_10m_dominant,wind_speed_10m_max,daylight_duration,sunshine_duration&timezone=UTC)

  - [Open-Meteo - Historique des données (Lille)](https://archive-api.open-meteo.com/v1/archive?latitude=50.6339&longitude=3.0551&start_date=2026-11-06&end_date=2026-12-06&daily=sunrise,sunset,rain_sum,snowfall_sum,temperature_2m_max,temperature_2m_min,temperature_2m_mean,wind_direction_10m_dominant,wind_speed_10m_max,daylight_duration,sunshine_duration&timezone=UTC)

  - [Open-Meteo - Historique des données (Clermont-Ferrand)](https://archive-api.open-meteo.com/v1/archive?latitude=45.7797&longitude=3.0868&start_date=2026-11-06&end_date=2026-12-06&daily=sunrise,sunset,rain_sum,snowfall_sum,temperature_2m_max,temperature_2m_min,temperature_2m_mean,wind_direction_10m_dominant,wind_speed_10m_max,daylight_duration,sunshine_duration&timezone=UTC)

  - [Open-Meteo - Historique des données (Marseille)](https://archive-api.open-meteo.com/v1/archive?latitude=43.297&longitude=5.3811&start_date=2026-11-06&end_date=2026-12-06&daily=sunrise,sunset,rain_sum,snowfall_sum,temperature_2m_max,temperature_2m_min,temperature_2m_mean,wind_direction_10m_dominant,wind_speed_10m_max,daylight_duration,sunshine_duration&timezone=UTC)

  - [Open-Meteo - Historique des données (Brest)](https://archive-api.open-meteo.com/v1/archive?latitude=48.3903&longitude=-4.4863&start_date=2026-11-06&end_date=2026-12-06&daily=sunrise,sunset,rain_sum,snowfall_sum,temperature_2m_max,temperature_2m_min,temperature_2m_mean,wind_direction_10m_dominant,wind_speed_10m_max,daylight_duration,sunshine_duration&timezone=UTC)

  - [Open-Meteo - Historique des données (Strasbourg)](https://archive-api.open-meteo.com/v1/archive?latitude=48.5839&longitude=7.7455&start_date=2026-11-06&end_date=2026-12-06&daily=sunrise,sunset,rain_sum,snowfall_sum,temperature_2m_max,temperature_2m_min,temperature_2m_mean,wind_direction_10m_dominant,wind_speed_10m_max,daylight_duration,sunshine_duration&timezone=UTC)

  - [Open-Meteo - Historique des données (Toulouse)](https://archive-api.open-meteo.com/v1/archive?latitude=43.6043&longitude=1.4437&start_date=2026-11-06&end_date=2026-12-06&daily=sunrise,sunset,rain_sum,snowfall_sum,temperature_2m_max,temperature_2m_min,temperature_2m_mean,wind_direction_10m_dominant,wind_speed_10m_max,daylight_duration,sunshine_duration&timezone=UTC)


- **Champs mesurés** :
  - Température (°C),
  - Pluie (mm),
  - Neige (cm),
  - Direction du vent (°) et vitesse (km/h),
  - Heure du lever du soleil (UTC ISO 8601),
  - Heure du coucher du soleil (UTC ISO 8601),
  - Durée d'ensoleillement (s),
  - Durée de la nuit (s),


- **Fréquence de mise à jour** :
  Actualisation toutes les heures à toutes les 6h au maximum.

- **Limites de débit** :
  Par adresse IP, 600 appels par minute, 5 000 par heure, 10 000 par jour et 300 000 par mois.


### 2. Traitement par lots (historique)

Les 30 jours d'historique sont récupérés dynamiquement, puis enregistrés sous `data/raw/open_meteo_raw.jsonl`.
- **Nettoyage (`batch/transform.py`)** :
  - vérification des unités (`°C`, `mm`, `cm`, `km/h`, `s`) et des types (`float`, `DATE`),
  - dates et heures (`sunrise`, `sunset`) normalisées en UTC (ISO 8601),
  - calcul de `night = 86400 - daylight` et renommage simple des colonnes (`temp_min`, `wind_speed`, `wind_dir`...),
  - suppression des doublons sur `(station_id, day)`,
  - rejet dans `weather_rejects` (avec la raison) des valeurs manquantes, invalides ou négatives,
- **Chargement (`batch/load.py`)** : chargement idempotent dans PostgreSQL (`INSERT ... ON CONFLICT (station_id, day) DO UPDATE`) et incrémental (reprise à la dernière date chargée `MAX(day)` par station).