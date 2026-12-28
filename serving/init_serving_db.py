import sqlite3
from pathlib import Path

DB_PATH = Path("dashboard.db")

AXES_META = [
    ("bd_anfa_casablanca", "Bd d'Anfa", 33.5898, -7.6326, 45.0, 6.0),
    ("autoroute_aeroport_casa", "Autoroute Aéroport", 33.4370, -7.6010, 90.0, 14.0),
    ("corniche_ain_diab", "Corniche Aïn Diab", 33.5912, -7.6695, 50.0, 5.5),
    ("bd_al_qods_ain_chock", "Bd Al Qods (Aïn Chock)", 33.5415, -7.6240, 60.0, 7.5),
    ("bd_zerktouni", "Bd Zerktouni", 33.5840, -7.6270, 45.0, 5.2),
    ("bd_mohammed_vi", "Bd Mohammed VI", 33.5750, -7.5950, 50.0, 8.0),
    ("sidi_maarouf_rocade", "Sidi Maârouf / Rocade", 33.5370, -7.6520, 70.0, 6.8),
    ("autoroute_rabat_ain_sebaa", "Autoroute Rabat (Aïn Sebaâ)", 33.6120, -7.5520, 90.0, 9.5),
]

def main() -> None:
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS axes_geo (
            axis_id TEXT PRIMARY KEY,
            label TEXT NOT NULL,
            lat REAL NOT NULL,
            lon REAL NOT NULL,
            free_flow_speed_kmh REAL NOT NULL,
            length_km REAL NOT NULL
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS stream_live_axis (
            axis_id TEXT PRIMARY KEY,
            event_ts TEXT NOT NULL,
            current_speed_kmh REAL NOT NULL,
            free_flow_speed_kmh REAL NOT NULL,
            congestion_index REAL NOT NULL,
            predicted_congestion REAL NOT NULL,
            delay_seconds INTEGER NOT NULL,
            traffic_state TEXT NOT NULL,
            source_mode TEXT NOT NULL
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS gold_batch_axis (
            axis_id TEXT PRIMARY KEY,
            observations_count INTEGER NOT NULL,
            avg_current_speed_kmh REAL NOT NULL,
            avg_free_flow_speed_kmh REAL NOT NULL,
            avg_congestion_index REAL NOT NULL,
            avg_delay_seconds REAL NOT NULL,
            latest_traffic_state TEXT NOT NULL
        )
    """)

    cur.executemany(
        """
        INSERT OR REPLACE INTO axes_geo
        (axis_id, label, lat, lon, free_flow_speed_kmh, length_km)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        AXES_META,
    )

    conn.commit()
    conn.close()
    print(f"[OK] {len(AXES_META)} axes initialisés dans dashboard.db")

if __name__ == "__main__":
    main()
