import argparse
import json
import random
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
import sys

sys.path.append(str(Path(__file__).resolve().parents[1]))
from serving.metrics_engine import compute_traffic_metrics

DB_PATH = Path("dashboard.db")

def upsert_stream_row(conn: sqlite3.Connection, axis_id: str, curr_speed: float, free_speed: float, length_km: float, mode: str) -> None:
    m = compute_traffic_metrics(curr_speed, free_speed, length_km, peak_factor=1.15)
    ts = datetime.now(timezone.utc).isoformat(timespec="seconds")
    conn.execute(
        """
        INSERT OR REPLACE INTO stream_live_axis (
            axis_id, event_ts, current_speed_kmh, free_flow_speed_kmh,
            congestion_index, predicted_congestion, delay_seconds, traffic_state, source_mode
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (axis_id, ts, curr_speed, free_speed, m.congestion_index, m.predicted_congestion, m.delay_seconds, m.traffic_state, mode),
    )

def run_simulated(iterations: int, sleep_sec: float, mode: str) -> None:
    conn = sqlite3.connect(DB_PATH)
    axes = conn.execute("SELECT axis_id, free_flow_speed_kmh, length_km FROM axes_geo").fetchall()
    if not axes:
        raise RuntimeError("axes_geo est vide. Lancez d'abord serving/init_serving_db.py.")

    rng = random.Random(42)
    for i in range(iterations):
        for axis_id, free_speed, length_km in axes:
            base = free_speed * (0.35 if "anfa" in axis_id else (0.55 if "aeroport" in axis_id else 0.82))
            curr_speed = round(max(4.0, min(free_speed, base + rng.uniform(-6.0, 6.0))), 1)
            upsert_stream_row(conn, axis_id, curr_speed, free_speed, length_km, mode)
        conn.commit()
        print(f"[STREAM:{mode}] Lot {i+1}/{iterations} écrit dans dashboard.db")
        if i + 1 < iterations:
            time.sleep(sleep_sec)
    conn.close()

def run_kafka(bootstrap: str, topic: str, from_beginning: bool) -> None:
    try:
        from kafka import KafkaConsumer  # pip install kafka-python
    except ImportError as exc:
        raise RuntimeError("Installez kafka-python ou utilisez --simulate.") from exc

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        auto_offset_reset="earliest" if from_beginning else "latest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    conn = sqlite3.connect(DB_PATH)
    axes_map = {
        r[0]: (r[1], r[2])
        for r in conn.execute("SELECT axis_id, free_flow_speed_kmh, length_km FROM axes_geo").fetchall()
    }
    mode = "kappa_replay" if from_beginning else "kappa_live"
    print(f"[KAFKA:{mode}] Écoute sur {topic} ({bootstrap})...")
    for msg in consumer:
        payload = msg.value or {}
        axis_id = payload.get("axis_id")
        if axis_id not in axes_map:
            continue
        free_speed, length_km = axes_map[axis_id]
        curr_speed = float(payload.get("current_speed_kmh", free_speed * 0.5))
        upsert_stream_row(conn, axis_id, curr_speed, free_speed, length_km, mode)
        conn.commit()

def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--simulate", action="store_true")
    parser.add_argument("--mode", default="lambda_stream")
    parser.add_argument("--iterations", type=int, default=3)
    parser.add_argument("--sleep", type=float, default=2.0)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="traffic.raw.casablanca")
    parser.add_argument("--replay", action="store_true", help="Rejeu Kappa depuis le début du topic")
    args = parser.parse_args()

    if args.simulate:
        run_simulated(args.iterations, args.sleep, args.mode)
    else:
        run_kafka(args.bootstrap, args.topic, args.replay)

if __name__ == "__main__":
    main()