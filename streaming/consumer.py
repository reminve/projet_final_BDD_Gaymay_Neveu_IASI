"""Consommateur Kafka idempotent : écrit dans PostgreSQL, met à jour Redis et route les rejets."""

import json
import math
import os
from datetime import datetime, timezone

import psycopg2
import redis
from confluent_kafka import Consumer, KafkaException, Producer
from dotenv import load_dotenv

from stations import STATION_IDS

load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_MESURES = os.getenv("KAFKA_TOPIC_MESURES", "meteo-mesures")
TOPIC_REJETS = os.getenv("KAFKA_TOPIC_REJETS", "meteo-rejets")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "meteo-postgres-consumer")


def validate_message(data: dict) -> tuple[bool, str]:
    """Valide les champs obligatoires, types et bornes physiques d'une mesure."""
    if not isinstance(data, dict):
        return False, "le message doit être un objet JSON"

    required = ("station_id", "measured_at", "temperature", "humidity", "wind_speed")
    for field in required:
        if field not in data or data[field] is None:
            return False, f"champ manquant: {field}"

    if not isinstance(data["station_id"], str) or data["station_id"] not in STATION_IDS:
        return False, f"station_id inconnu: {data['station_id']}"

    measured_at = data["measured_at"]
    if not isinstance(measured_at, str):
        return False, "measured_at doit être une date ISO 8601"
    try:
        timestamp = datetime.fromisoformat(measured_at.replace("Z", "+00:00"))
    except ValueError:
        return False, "measured_at invalide"
    if timestamp.tzinfo is None:
        return False, "measured_at doit inclure un fuseau horaire"

    if any(isinstance(data[field], bool) for field in ("temperature", "humidity", "wind_speed")):
        return False, "valeur numérique invalide"
    try:
        temp = float(data["temperature"])
        hum = float(data["humidity"])
        wind = float(data["wind_speed"])
    except (TypeError, ValueError, OverflowError):
        return False, "valeur numérique invalide"

    if not all(math.isfinite(value) for value in (temp, hum, wind)):
        return False, "valeur numérique non finie"
    if not (-90.0 <= temp <= 60.0):
        return False, f"température hors bornes: {temp}"
    if not (0.0 <= hum <= 100.0):
        return False, f"humidité hors bornes: {hum}"
    if wind < 0.0:
        return False, f"vitesse du vent négative: {wind}"

    return True, ""


def send_to_rejects(
    reject_producer: Producer,
    key: bytes | None,
    raw_value: bytes | None,
    reason: str,
):
    """Publie le message invalide dans le topic de rejets sans bloquer le consommateur."""
    payload = {
        "reason": reason,
        "raw_payload": raw_value.decode("utf-8", errors="replace") if raw_value is not None else None,
        "rejected_at": datetime.now(timezone.utc).isoformat(),
    }
    delivery_errors = []

    def on_delivery(err, _msg):
        if err is not None:
            delivery_errors.append(str(err))

    reject_producer.produce(
        topic=TOPIC_REJETS,
        key=key,
        value=json.dumps(payload).encode("utf-8"),
        callback=on_delivery,
    )
    remaining = reject_producer.flush(timeout=10)
    if remaining:
        raise RuntimeError(f"{remaining} message(s) de rejet non confirmés après 10s")
    if delivery_errors:
        raise RuntimeError(f"Échec de publication du rejet : {'; '.join(delivery_errors)}")
    print(f"[consumer] Rejet -> {TOPIC_REJETS} ({reason})", flush=True)


def upsert_postgres(conn, data: dict):
    """Insertion idempotente dans weather_realtime."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO weather_realtime (
                station_id, measured_at, temperature, humidity, wind_speed
            )
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (station_id, measured_at) DO UPDATE SET
                temperature = EXCLUDED.temperature,
                humidity    = EXCLUDED.humidity,
                wind_speed  = EXCLUDED.wind_speed,
                updated_at  = now();
            """,
            (
                data["station_id"],
                data["measured_at"],
                float(data["temperature"]),
                float(data["humidity"]),
                float(data["wind_speed"]),
            ),
        )
    conn.commit()


def update_redis(r: redis.Redis, data: dict):
    """Mises à jour Redis idempotentes : dernière valeur par station et classements."""
    sid = data["station_id"]
    pipe = r.pipeline()
    pipe.hset(
        f"meteo:latest:{sid}",
        mapping={
            "station_id": sid,
            "name": data.get("name", sid),
            "measured_at": str(data["measured_at"]),
            "temperature": str(data["temperature"]),
            "humidity": str(data["humidity"]),
            "wind_speed": str(data["wind_speed"]),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        },
    )
    pipe.zadd("meteo:ranking:temp", {sid: float(data["temperature"])})
    pipe.zadd("meteo:ranking:wind", {sid: float(data["wind_speed"])})
    pipe.sadd("meteo:stations", sid)
    pipe.execute()


def main():
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "meteodb"),
        user=os.getenv("POSTGRES_USER", "meteo"),
        password=os.getenv("POSTGRES_PASSWORD", "change_me"),
    )

    r = redis.Redis(
        host=os.getenv("REDIS_HOST", "redis"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        decode_responses=True,
    )

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    reject_producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "enable.idempotence": True,
        "acks": "all",
    })

    consumer.subscribe([TOPIC_MESURES])
    print(f"[consumer] Démarré sur {TOPIC_MESURES} (rejets -> {TOPIC_REJETS})", flush=True)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())

            raw_value = msg.value()
            if raw_value is None:
                send_to_rejects(reject_producer, msg.key(), None, "message sans valeur")
                consumer.commit(message=msg, asynchronous=False)
                continue

            try:
                data = json.loads(raw_value.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                send_to_rejects(reject_producer, msg.key(), raw_value, f"JSON invalide: {exc}")
                consumer.commit(message=msg, asynchronous=False)
                continue

            is_valid, reason = validate_message(data)
            if not is_valid:
                send_to_rejects(reject_producer, msg.key(), raw_value, reason)
                consumer.commit(message=msg, asynchronous=False)
                continue

            try:
                upsert_postgres(conn, data)
                update_redis(r, data)
                consumer.commit(message=msg, asynchronous=False)
                print(f"[consumer] OK {data['station_id']} @ {data['measured_at']}", flush=True)
            except Exception:
                conn.rollback()
                raise

    except KeyboardInterrupt:
        print("[consumer] Arrêt demandé.", flush=True)
    finally:
        reject_producer.flush(timeout=5)
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
