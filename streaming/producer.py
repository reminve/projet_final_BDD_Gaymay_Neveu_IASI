"""Producteur Kafka pour les mesures météo temps réel (Open-Meteo) et mode simulation."""

import argparse
import json
import os
import time
from datetime import datetime, timezone
from functools import partial
from pathlib import Path

import requests
from confluent_kafka import Producer
from dotenv import load_dotenv

from stations import STATION_NAMES, STATIONS

load_dotenv()

API_URL = os.getenv("OPEN_METEO_FORECAST_URL", "https://api.open-meteo.com/v1/forecast")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC_MESURES", "meteo-mesures")
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SECONDS", "60"))
RAW_DATA_FILE = Path(os.getenv("RAW_DATA_DIR", "/app/data/raw")) / "open_meteo_raw.jsonl"
REQUEST_TIMEOUT = 10
MAX_RETRIES = 3


def delivery_report(err, msg, errors):
    if err is not None:
        print(f"[producer] Erreur livraison Kafka : {err}", flush=True)
        errors.append(str(err))


def flush_producer(producer: Producer, errors: list[str], timeout: float) -> None:
    remaining = producer.flush(timeout=timeout)
    if remaining:
        raise RuntimeError(f"{remaining} message(s) Kafka non confirmés après {timeout}s")
    if errors:
        details = "; ".join(errors)
        errors.clear()
        raise RuntimeError(f"Échec de livraison Kafka : {details}")


def fetch_current_weather(station: dict) -> dict:
    """Interroge Open-Meteo avec retries sur 429 et 5xx."""
    params = {
        "latitude": station["latitude"],
        "longitude": station["longitude"],
        "current": ["temperature_2m", "relative_humidity_2m", "wind_speed_10m"],
        "timezone": "UTC",
    }
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(API_URL, params=params, timeout=REQUEST_TIMEOUT)
            if resp.status_code == 429 or resp.status_code >= 500:
                raise requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
            resp.raise_for_status()
            current = resp.json()["current"]
            return {
                "station_id": station["station_id"],
                "name": station["name"],
                "measured_at": current["time"] + ":00Z" if len(current["time"]) == 16 else current["time"],
                "temperature": current["temperature_2m"],
                "humidity": current["relative_humidity_2m"],
                "wind_speed": current["wind_speed_10m"],
                "published_at": datetime.now(timezone.utc).isoformat(),
            }
        except (requests.RequestException, KeyError) as exc:
            if attempt == MAX_RETRIES:
                raise RuntimeError(f"Échec API pour {station['station_id']} après {MAX_RETRIES} tentatives: {exc}") from exc
            wait = 2 ** attempt
            print(f"[producer] Retry {attempt}/{MAX_RETRIES} pour {station['station_id']} dans {wait}s ({exc})", flush=True)
            time.sleep(wait)


def iter_simulation_records():
    """Génère des mesures depuis la couche brute JSONL ou des données synthétiques sans réseau."""
    if RAW_DATA_FILE.exists():
        print(f"[producer] Mode simulation : rejeu depuis {RAW_DATA_FILE}", flush=True)
        with RAW_DATA_FILE.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                daily = rec.get("payload", {}).get("daily", {})
                times = daily.get("time", [])
                temps = daily.get("temperature_2m_mean", [])
                winds = daily.get("wind_speed_10m_max", [])
                for i, day in enumerate(times):
                    yield {
                        "station_id": rec["station_id"],
                        "name": rec.get("name") or STATION_NAMES.get(rec["station_id"], rec["station_id"]),
                        "measured_at": f"{day}T12:00:00Z",
                        "temperature": temps[i] if i < len(temps) else 15.0,
                        "humidity": 65,
                        "wind_speed": winds[i] if i < len(winds) else 10.0,
                        "published_at": datetime.now(timezone.utc).isoformat(),
                    }
    else:
        print("[producer] Mode simulation : génération synthétique (aucun fichier brut trouvé)", flush=True)
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:00Z")
        for idx, station in enumerate(STATIONS):
            yield {
                "station_id": station["station_id"],
                "name": station["name"],
                "measured_at": now_iso,
                "temperature": round(12.0 + idx * 1.5, 1),
                "humidity": 60 + idx * 2,
                "wind_speed": round(8.0 + idx * 1.2, 1),
                "published_at": datetime.now(timezone.utc).isoformat(),
            }


def run_simulation(producer: Producer):
    count = 0
    delivery_errors = []
    for mesure in iter_simulation_records():
        producer.produce(
            topic=TOPIC,
            key=mesure["station_id"].encode("utf-8"),
            value=json.dumps(mesure).encode("utf-8"),
            callback=partial(delivery_report, errors=delivery_errors),
        )
        producer.poll(0)
        count += 1
    flush_producer(producer, delivery_errors, timeout=30)
    print(f"[producer] Simulation terminée : {count} message(s) publié(s).", flush=True)


def run_live(producer: Producer):
    print(f"[producer] Mode temps réel démarré (intervalle={POLL_INTERVAL}s, topic={TOPIC})", flush=True)
    while True:
        delivery_errors = []
        for station in STATIONS:
            try:
                mesure = fetch_current_weather(station)
                producer.produce(
                    topic=TOPIC,
                    key=station["station_id"].encode("utf-8"),
                    value=json.dumps(mesure).encode("utf-8"),
                    callback=partial(delivery_report, errors=delivery_errors),
                )
                producer.poll(0)
                print(f"[producer] {station['station_id']} -> {mesure['temperature']}°C", flush=True)
            except Exception as exc:
                print(f"[producer] Erreur {station['station_id']}: {exc}", flush=True)
        try:
            flush_producer(producer, delivery_errors, timeout=10)
        except RuntimeError as exc:
            print(f"[producer] {exc}", flush=True)
        time.sleep(POLL_INTERVAL)


def main():
    parser = argparse.ArgumentParser(description="Producteur Kafka météo Open-Meteo")
    parser.add_argument("--simulation", action="store_true", help="Rejoue l'historique sans réseau")
    args = parser.parse_args()

    sim_env = os.getenv("SIMULATION_MODE", "false").lower() in ("1", "true", "yes")
    simulation = args.simulation or sim_env
    if POLL_INTERVAL <= 0:
        parser.error("POLL_INTERVAL_SECONDS doit être strictement positif")

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": "meteo-producer",
        "enable.idempotence": True,
        "acks": "all",
        "retries": 5,
        "message.timeout.ms": 30000,
    })

    try:
        if simulation:
            run_simulation(producer)
        else:
            run_live(producer)
    except KeyboardInterrupt:
        print("[producer] Arrêt demandé.", flush=True)
    finally:
        try:
            producer.flush(timeout=5)
        except Exception as exc:
            print(f"[producer] Erreur pendant l'arrêt : {exc}", flush=True)


if __name__ == "__main__":
    main()
