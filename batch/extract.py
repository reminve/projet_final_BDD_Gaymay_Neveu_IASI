import json
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

from batch.stations import DAILY_VARS

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"


def fetch_history(station, start_date, end_date, url=ARCHIVE_URL):
    params = {
        "latitude": station["latitude"],
        "longitude": station["longitude"],
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "daily": ",".join(DAILY_VARS),
        "timezone": "UTC",
    }

    for attempt in range(1, 4):
        resp = requests.get(url, params=params, timeout=15)
        if resp.status_code in (429, 500, 502, 503, 504) and attempt < 3:
            time.sleep(2 ** attempt)
            continue
        resp.raise_for_status()
        return {
            "fetched_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "station_id": station["station_id"],
            "payload": resp.json(),
        }


def save_raw_jsonl(records, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def load_raw_jsonl(path):
    records = []
    with Path(path).open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                records.append(json.loads(line))
    return records
