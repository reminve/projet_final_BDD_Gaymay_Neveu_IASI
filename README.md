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

### 3. Modélisation (PostgreSQL, Redis, Kafka)

- **Clé naturelle** :
  - Historique (lots) : `(station_id, day)`
  - Temps réel (flux) : `(station_id, measured_at)`
- **Schéma PostgreSQL (`db/init.sql`)** :

```sql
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
```
- **Structures Redis** :
  - `HSET meteo:latest:<station_id>` : dernière mesure connue par station (`temperature`, `humidity`, `wind_speed`, `measured_at`, `updated_at`).
  - `ZADD meteo:ranking:temp` et `ZADD meteo:ranking:wind` : classements temps réel des stations par température et vitesse du vent.
  - `SADD meteo:stations` : ensemble des stations actives.
- **Clé Kafka** : `station_id` (ex. `paris`), afin de garantir l'ordre chronologique des mesures par station au sein d'une même partition.

### 4. Flux quasi temps réel (`streaming/`)

- **Initialisation Kafka** : le service `kafka-init` crée les topics de mesures et de rejets avant le démarrage des applications, avec 7 partitions par défaut (configurable avec `KAFKA_TOPIC_PARTITIONS`) et une réplication adaptée au broker unique. Un topic déjà existant n'est pas recréé ni redécoupé, afin de ne pas modifier la répartition des clés et compromettre l'ordre des messages.
- **Producteur (`streaming/producer.py`)** : interroge Open-Meteo (`/v1/forecast`) à intervalle régulier (`POLL_INTERVAL_SECONDS`), avec timeout de 10 s et retries exponentiels sur erreurs `429` et `5xx`. Kafka utilise `acks=all` et la production idempotente ; les erreurs de livraison sont signalées. Un mode `--simulation` (ou `SIMULATION_MODE=true`) rejoue `data/raw/open_meteo_raw.jsonl` sans appeler l'API ni attendre entre les messages. Si le fichier n'existe pas, il publie un jeu synthétique pour permettre un essai sans réseau.
- **Ordre Kafka** : la clé est `station_id` ; toutes les mesures d'une station restent dans la même partition, ce qui conserve leur ordre de publication.
- **Consommateur (`streaming/consumer.py`)** :
  - Valide la structure, les dates ISO 8601 avec fuseau et les bornes/types numériques ; les messages invalides vont dans `meteo-rejets`. Leur offset n'est validé qu'après confirmation de livraison du rejet.
  - **Doublons et reprise après panne** : PostgreSQL utilise la clé `(station_id, measured_at)` et `ON CONFLICT DO UPDATE`. L'auto-commit Kafka est désactivé ; l'offset n'est validé qu'après l'écriture PostgreSQL et la mise à jour Redis. Un crash avant le commit entraîne donc un rejeu, sans doublon PostgreSQL et avec une mise à jour Redis réapplicable. Le traitement fournit une garantie « au moins une fois », pas une transaction distribuée entre Kafka, PostgreSQL et Redis.
  - Redis conserve la mesure courante par station (`HSET`), les classements (`ZADD`) et les stations actives (`SADD`).

### 5. Restitution (Streamlit)

Le tableau de bord (`dashboard/app.py`) présente deux vues :

- **Historique** : filtre les dates, les stations et l'indicateur choisi ; les séries quotidiennes (`temp_min`, `temp_max`, `temp_mean`, pluie, neige ou vent) et le tableau détaillé sont lus dans PostgreSQL (`weather_daily`).
- **Temps réel** : affiche les dernières températures, humidités et vitesses du vent par station, ainsi que les classements de température et de vent, lus directement dans Redis (`meteo:latest:*` et `meteo:ranking:*`).

### 6. Lancement du projet depuis zéro

Prérequis : Git et Docker Desktop avec Docker Compose, démarré.

1. Cloner le dépôt et se placer à sa racine :

   ```powershell
   git clone https://github.com/reminve/projet_final_BDD_Gaymay_Neveu_IASI.git
   cd projet_final_BDD_Gaymay_Neveu_IASI
   ```

2. Créer la configuration locale (ne pas remplacer un `.env` déjà configuré) :

   ```powershell
   if (-not (Test-Path .env)) { Copy-Item .env.example .env }
   ```

3. Démarrer l'ensemble de la plateforme :

   ```powershell
   docker compose up --build
   ```

   Compose démarre PostgreSQL, Kafka, Redis, initialise les tables et les topics, charge l'historique batch, puis lance le producteur, le consommateur et le dashboard. Le tableau de bord est disponible sur <http://localhost:8501> (port modifiable avec `DASHBOARD_PORT` dans `.env`).

4. Dans le tableau de bord, choisir **Historique** pour explorer les données batch PostgreSQL, ou **Temps réel** pour consulter les valeurs et classements Redis alimentés par Kafka. Laisser tourner le producteur pour maintenir la vue temps réel à jour.

Pour une démonstration sans réseau, arrêter la stack, régler `SIMULATION_MODE=true` dans `.env`, puis relancer `docker compose up --build`. Le lot (`batch`) recharge alors depuis `data/raw/open_meteo_raw.jsonl` s'il est présent (ou s'arrête proprement sans erreur) et le producteur rejoue la couche brute (ou des mesures synthétiques si le fichier brut manque).

Commandes utiles :

```powershell
docker compose ps
docker compose logs -f dashboard producer consumer
docker compose down
```

Le volume PostgreSQL est conservé après `docker compose down`. Pour repartir avec une base vide, utiliser `docker compose down -v` ; cette commande supprime définitivement les données stockées dans le volume. Ne jamais versionner le vrai `.env` : `.env.example` est le modèle à adapter.

### 7. Vérification Kafka

Les topics sont créés par Compose avant le démarrage des applications. Pour examiner le flux, consulter `docker compose logs -f kafka-init producer consumer` et lister les topics avec :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Le consommateur et le producteur ont également des tests de validation dans l'image `streaming` :

```powershell
docker compose run --rm --no-deps producer python -m unittest -v test_consumer
```

Pour vérifier le routage d'un message invalide vers le topic `meteo-rejets` :

```powershell
'{"station_id":"paris","measured_at":"invalide","temperature":999}' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic meteo-mesures
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic meteo-rejets --from-beginning --max-messages 1
```

### 8. Répartition du travail

- **Matthieu GAYMAY** : cadrage et choix de l'API Open-Meteo, socle Docker / PostgreSQL (`db/init.sql`, `docker-compose.yml`), traitement par lots historique (`batch/` : extraction JSON Lines, nettoyage, chargement idempotent/incrémental, table de rejets et mode simulation hors-ligne), enrichissement des visualisations Streamlit (cartes de France, ensoleillement/nuit, température vs humidité), refactoring général du code et finalisation du `README.md`.
- **Rémi NEVEU** : initialisation du dépôt et configuration (`.env.example`), pipeline temps réel Kafka & Redis (`streaming/` : topics, producteur, consommateur idempotent, topic de rejets, mode `--simulation`, tests unitaires `test_consumer.py`), création du tableau de bord Streamlit (`dashboard/`) et documentation de lancement.

### 9. Utilisation d'outils d'IA

Nous avons utilisé l'IA comme aide à la rédaction du cadrage et de la documentation (`README.md`), à la mise en forme du frontend Streamlit (`dashboard/app.py`), au nettoyage/simplification du code Python et à la vérification de la configuration Docker. L'ensemble du code a été relu, adapté et validé par le binôme.
