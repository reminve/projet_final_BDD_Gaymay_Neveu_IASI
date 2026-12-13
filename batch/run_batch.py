import argparse
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from dotenv import load_dotenv

from batch.extract import ARCHIVE_URL, fetch_history, load_raw_jsonl, save_raw_jsonl
from batch.load import connect, get_last_dates, load_daily, load_rejects, upsert_stations
from batch.stations import STATIONS
from batch.transform import clean_data


def main():
    load_dotenv()

    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=int(os.getenv("BATCH_DAYS", "30")))
    parser.add_argument("--full", action="store_true", help="Recharge toute la periode (idempotent)")
    parser.add_argument("--simulation", action="store_true", help="Charge depuis la couche brute sans reseau")
    args = parser.parse_args()

    sim_env = os.getenv("SIMULATION_MODE", "false").lower() in ("1", "true", "yes")
    simulation = args.simulation or sim_env

    url = os.getenv("OPEN_METEO_ARCHIVE_URL", ARCHIVE_URL)
    raw_file = Path(os.getenv("RAW_DATA_DIR", "data/raw")) / "open_meteo_raw.jsonl"
    end_date = datetime.now(timezone.utc).date() - timedelta(days=2)
    default_start = end_date - timedelta(days=args.days)

    with connect() as conn:
        upsert_stations(conn)
        last_dates = {} if args.full else get_last_dates(conn)

        if simulation:
            if not raw_file.exists():
                print("Mode simulation sans fichier brut : aucun chargement historique.")
                return
            print(f"Mode simulation : lecture de {raw_file}")
            raw_records = load_raw_jsonl(raw_file)
        else:
            raw_records = []
            for station in STATIONS:
                last_day = last_dates.get(station["station_id"])
                start_date = (last_day + timedelta(days=1)) if last_day else default_start
                if start_date > end_date:
                    continue
                print(f"Extraction {station['station_id']} : {start_date} -> {end_date}")
                raw_records.append(fetch_history(station, start_date, end_date, url=url))

            if not raw_records:
                print("Base deja a jour, rien a charger.")
                return

            save_raw_jsonl(raw_records, raw_file)

        valid, rejects = clean_data(raw_records, last_dates=last_dates)
        loaded = load_daily(conn, valid)
        rejected = load_rejects(conn, rejects)

        print(f"Termine : {loaded} lignes chargees, {rejected} rejets.")


if __name__ == "__main__":
    main()
