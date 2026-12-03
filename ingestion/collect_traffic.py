import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()

TOMTOM_API_KEY = os.getenv("TOMTOM_API_KEY")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "traffic.raw.tomtom")
POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "900"))  # 15 min par défaut

if not TOMTOM_API_KEY:
    raise ValueError(
        "TOMTOM_API_KEY est manquante. Ajoutez-la dans votre fichier .env avant de lancer la collecte."
    )

LOCATIONS = {
    "bd_anfa_casablanca": {"lat": 33.5883, "lon": -7.6324},
    "autoroute_aeroport_casa": {"lat": 33.5050, "lon": -7.6100},
    "corniche_ain_diab": {"lat": 33.5925, "lon": -7.6740},
    "bd_zerktouni_casablanca": {"lat": 33.5815, "lon": -7.6328},
    "bd_corniche_rocade_so": {"lat": 33.5755, "lon": -7.6850},
    "sortie_autoroute_rabat_casa": {"lat": 33.6055, "lon": -7.5480},
    "sortie_autoroute_el_jadida_casa": {"lat": 33.5280, "lon": -7.6680},
}

BACKUP_DIR = Path("data_backup")
BACKUP_DIR.mkdir(parents=True, exist_ok=True)

TOMTOM_FLOW_URL = "https://api.tomtom.com/traffic/services/4/flowSegmentData/absolute/10/json"


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )


def fetch_flow_segment(lat: float, lon: float) -> dict:
    params = {
        "point": f"{lat},{lon}",
        "unit": "KMPH",
        "key": TOMTOM_API_KEY,
    }
    response = requests.get(TOMTOM_FLOW_URL, params=params, timeout=15)
    response.raise_for_status()
    data = response.json()
    return data.get("flowSegmentData", data)


def append_backup(record: dict) -> None:
    day_str = datetime.now(timezone.utc).strftime("%Y%m%d")
    backup_file = BACKUP_DIR / f"tomtom_flow_{day_str}.jsonl"
    with backup_file.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def run_collector() -> None:
    producer = create_producer()
    print(
        f"Collecte TomTom -> Kafka démarrée ({len(LOCATIONS)} axes, topic={KAFKA_TOPIC}, intervalle={POLL_INTERVAL_SECONDS}s)..."
    )

    try:
        while True:
            for location_name, coords in LOCATIONS.items():
                ingested_at = datetime.now(timezone.utc).isoformat()
                try:
                    raw_flow = fetch_flow_segment(coords["lat"], coords["lon"])
                    payload = {
                        "ingested_at": ingested_at,
                        "source": "tomtom_flow_segment_api",
                        "location_name": location_name,
                        "coordinates": coords,
                        "raw_flow": raw_flow,
                        "@version": "4",
                    }
                    producer.send(KAFKA_TOPIC, key=location_name, value=payload)
                    append_backup(payload)
                    print(f"[OK] {location_name} envoyé à {ingested_at}")
                except Exception as exc:
                    print(f"[ERREUR] {location_name} : {exc}")

            producer.flush()
            time.sleep(POLL_INTERVAL_SECONDS)
    except KeyboardInterrupt:
        print("\nArrêt de la collecte demandé.")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    run_collector()