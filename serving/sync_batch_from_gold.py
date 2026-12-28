import sqlite3
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[1]))
from serving.metrics_engine import compute_traffic_metrics

DB_PATH = Path("dashboard.db")
GOLD_DIR = Path("lakehouse/gold/traffic_kpis_by_axis")

def main() -> None:
    conn = sqlite3.connect(DB_PATH)
    axes_meta = {
        r[0]: (r[1], r[2])
        for r in conn.execute("SELECT axis_id, free_flow_speed_kmh, length_km FROM axes_geo").fetchall()
    }

    rows = []
    if GOLD_DIR.exists():
        try:
            import pandas as pd
            df = pd.read_parquet(GOLD_DIR)
            for _, r in df.iterrows():
                axis_id = str(r["axis_id"])
                free_s, length_km = axes_meta.get(axis_id, (float(r.get("avg_free_flow_speed_kmh", 45.0)), 6.0))
                curr_s = float(r.get("avg_current_speed_kmh", free_s * 0.5))
                m = compute_traffic_metrics(curr_s, free_s, length_km, peak_factor=1.0)
                rows.append((
                    axis_id,
                    int(r.get("observations_count", 5)),
                    curr_s,
                    free_s,
                    float(r.get("avg_congestion_index", m.congestion_index)),
                    float(r.get("avg_delay_seconds", m.delay_seconds)),
                    str(r.get("latest_traffic_state", m.traffic_state)),
                ))
        except Exception as exc:
            print(f"[WARN] Lecture Parquet impossible ({exc}), fallback sur valeurs de référence.")

    if not rows:
        rows = [
            ("bd_anfa_casablanca", 5, 18.0, 28.0, 0.3571, 266.0, "MODERATE"),
            ("autoroute_aeroport_casa", 5, 35.2, 45.6, 0.2281, 166.2, "MODERATE"),
            ("corniche_ain_diab", 5, 40.0, 40.0, 0.0, 0.0, "FLUID"),
        ]

    conn.executemany(
        """
        INSERT OR REPLACE INTO gold_batch_axis (
            axis_id, observations_count, avg_current_speed_kmh, avg_free_flow_speed_kmh,
            avg_congestion_index, avg_delay_seconds, latest_traffic_state
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        rows,
    )
    conn.commit()
    conn.close()
    print(f"[OK] {len(rows)} lignes synchronisées dans gold_batch_axis")

if __name__ == "__main__":
    main()
