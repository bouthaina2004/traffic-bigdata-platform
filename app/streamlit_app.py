import sqlite3
from pathlib import Path
import pandas as pd
import streamlit as st
import streamlit.components.v1 as components

st.set_page_config(
    page_title="CasaPulse — Mobility Studio",
    page_icon="🚦",
    layout="wide",
    initial_sidebar_state="expanded",
)

db_path = Path("dashboard.db")

@st.cache_data(ttl=15)
def load_tables(path: str) -> dict[str, pd.DataFrame]:
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    names = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
    out: dict[str, pd.DataFrame] = {}
    for name in names:
        try:
            out[name] = pd.read_sql_query(f"SELECT * FROM {name}", conn)
        except Exception:
            pass
    conn.close()
    return out

# --- Barre latérale : Navigation + Thème ---
with st.sidebar:
    st.markdown("## 🚦 CasaPulse")
    st.caption("Plateforme décisionnelle · Trafic Casablanca")
    st.divider()

    page = st.radio(
        "Navigation",
        [
            "Synthèse & Trafic",
            "Simulateur",
            "Grafana Live",
            "Gouvernance",
        ],
    )

    st.divider()
    theme_mode = st.segmented_control(
        "Thème",
        options=["Clair", "Sombre"],
        default="Clair",
    )
    grafana_url = st.text_input("URL Grafana", value="http://localhost:3000")
    iframe_height = st.slider("Hauteur Grafana (px)", 480, 950, 720, step=20)

    st.divider()
    st.caption("Services : Kafbat UI (:8080) · MLflow (:5000)")

is_dark = theme_mode == "Sombre"

if is_dark:
    p = {
        "bg": "#111315",
        "surface": "#1a1d21",
        "surface_alt": "#22262c",
        "border": "#2f353d",
        "text": "#f3f4f6",
        "muted": "#b0b7c3",
        "primary": "#10b981",      # Émeraude
        "primary_soft": "rgba(16, 185, 129, 0.16)",
        "accent": "#f59e0b",       # Ambre
        "danger": "#ef4444",
    }
else:
    p = {
        "bg": "#f5f4f0",           # Fond crème/gris très doux
        "surface": "#ffffff",
        "surface_alt": "#f0eee9",
        "border": "#dcd9d0",
        "text": "#1c1917",         # Charbon chaud
        "muted": "#57534e",
        "primary": "#0f766e",      # Vert sarcelle / émeraude profond
        "primary_soft": "rgba(15, 118, 110, 0.10)",
        "accent": "#b45309",       # Ambre / cuivre
        "danger": "#b91c1c",
    }

st.markdown(
    f"""
    <style>
      .stApp, [data-testid="stAppViewContainer"], [data-testid="stHeader"] {{
        background-color: {p["bg"]} !important;
        color: {p["text"]} !important;
      }}
      [data-testid="stSidebar"] {{
        background-color: {p["surface"]} !important;
        border-right: 1px solid {p["border"]};
      }}
      .stMarkdown, .stMarkdown p, .stMarkdown span, .stMarkdown h1, .stMarkdown h2, .stMarkdown h3, .stMarkdown h4,
      label, [data-testid="stWidgetLabel"] p, [data-testid="stMetricLabel"], [data-testid="stCaptionContainer"] {{
        color: {p["text"]} !important;
      }}
      [data-testid="stMetricValue"] {{
        color: {p["primary"]} !important;
      }}
      .top-banner {{
        display: flex;
        justify-content: space-between;
        align-items: center;
        padding: 1rem 1.35rem;
        border-radius: 14px;
        background: {p["surface"]};
        border: 1px solid {p["border"]};
        border-left: 6px solid {p["primary"]};
        margin-bottom: 1.1rem;
      }}
      .top-banner h1 {{
        margin: 0;
        font-size: 1.35rem;
        font-weight: 700;
        color: {p["text"]} !important;
      }}
      .top-banner p {{
        margin: 0.2rem 0 0 0;
        font-size: 0.9rem;
        color: {p["muted"]} !important;
      }}
      .tag {{
        display: inline-block;
        padding: 0.25rem 0.7rem;
        border-radius: 999px;
        font-size: 0.78rem;
        font-weight: 600;
        background: {p["primary_soft"]};
        color: {p["primary"]} !important;
        border: 1px solid {p["primary"]};
        margin-left: 0.4rem;
      }}
      .bento-card {{
        background: {p["surface"]};
        border: 1px solid {p["border"]};
        border-radius: 14px;
        padding: 1rem 1.1rem;
        margin-bottom: 0.75rem;
      }}
      .bento-label {{
        font-size: 0.75rem;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 0.05em;
        color: {p["muted"]} !important;
      }}
      .bento-value {{
        font-size: 1.45rem;
        font-weight: 700;
        color: {p["text"]} !important;
        margin-top: 0.15rem;
      }}
      .bento-sub {{
        font-size: 0.8rem;
        color: {p["accent"]} !important;
        margin-top: 0.15rem;
      }}
    </style>
    """,
    unsafe_allow_html=True,
)

# --- En-tête compact ---
st.markdown(
    f"""
    <div class="top-banner">
      <div>
        <h1>{page} · Casablanca Traffic</h1>
        <p>Architecture Médaillon (Bronze → Silver → Gold) · Spark SQL Cube · MLlib <b>rf_congestion_v1</b></p>
      </div>
      <div>
        <span class="tag">Serving: SQLite</span>
        <span class="tag">Repo: fd80364</span>
      </div>
    </div>
    """,
    unsafe_allow_html=True,
)

# --- PAGE 1 : SYNTHÈSE & TRAFIC (Mise en page Bento : KPI à gauche, données à droite) ---
if page == "Synthèse & Trafic":
    col_kpi, col_main = st.columns([1, 3], gap="large")

    with col_kpi:
        for lbl, val, sub in [
            ("Modèle actif", "rf_congestion_v1", "Spark MLlib · MLflow"),
            ("Score R²", "0.8007", "Validation locale"),
            ("RMSE", "0.0694", "Indice congestion"),
            ("MAE", "0.0544", "Écart absolu moyen"),
        ]:
            st.markdown(
                f"""
                <div class="bento-card">
                  <div class="bento-label">{lbl}</div>
                  <div class="bento-value">{val}</div>
                  <div class="bento-sub">{sub}</div>
                </div>
                """,
                unsafe_allow_html=True,
            )

    with col_main:
        if not db_path.exists():
            st.error("Base `dashboard.db` introuvable. Lancez `python spark_jobs\\run_pipeline_e2e.py`.")
        else:
            tables = load_tables(str(db_path.resolve()))
            if not tables:
                st.warning("Aucune table trouvée dans `dashboard.db`.")
            else:
                f1, f2 = st.columns([1, 1])
                table_name = f1.selectbox("Source (table SQLite)", list(tables.keys()))
                df = tables[table_name].copy()

                axis_cols = [c for c in df.columns if "axis" in c.lower()]
                if axis_cols:
                    col_axis = axis_cols[0]
                    axes = ["Tous les axes"] + sorted(df[col_axis].dropna().astype(str).unique().tolist())
                    selected_axis = f2.selectbox("Filtrer par axe", axes)
                    if selected_axis != "Tous les axes":
                        df = df[df[col_axis].astype(str) == selected_axis]

                num_cols = df.select_dtypes(include="number").columns.tolist()
                if num_cols:
                    metric = st.selectbox("Indicateur affiché sur le graphique", num_cols)
                    chart_df = df.set_index(df[axis_cols[0]].astype(str))[[metric]] if axis_cols else df[[metric]]
                    st.bar_chart(chart_df, color=p["primary"])

                st.dataframe(df, width="stretch", hide_index=True)

# --- PAGE 2 : SIMULATEUR ---
elif page == "Simulateur":
    left, right = st.columns([1.2, 1], gap="large")
    with left:
        st.markdown("### Paramètres du tronçon")
        free_speed = st.slider("Vitesse fluide estimée (km/h)", 20.0, 90.0, 45.0)
        curr_speed = st.slider("Vitesse observée (km/h)", 5.0, 90.0, 22.0)
        distance_km = st.slider("Longueur du tronçon (km)", 1.0, 20.0, 6.0)

    speed_ratio = min(1.0, curr_speed / max(free_speed, 0.1))
    congestion_idx = round(max(0.0, min(1.0, 1.0 - speed_ratio)), 4)
    delay_sec = int(max(0.0, (distance_km / max(curr_speed, 0.1) - distance_km / max(free_speed, 0.1)) * 3600))
    state = "FLUID" if congestion_idx < 0.2 else ("MODERATE" if congestion_idx < 0.5 else "SATURATED")
    state_color = p["primary"] if state == "FLUID" else (p["accent"] if state == "MODERATE" else p["danger"])

    with right:
        st.markdown("### Résultat estimé")
        st.markdown(
            f"""
            <div class="bento-card" style="border-left: 6px solid {state_color};">
              <div class="bento-label">État du trafic</div>
              <div class="bento-value" style="color: {state_color} !important;">{state}</div>
              <div class="bento-sub">Indice de congestion : {congestion_idx:.4f}</div>
            </div>
            <div class="bento-card">
              <div class="bento-label">Retard estimé</div>
              <div class="bento-value">{delay_sec} s</div>
              <div class="bento-sub">Par rapport à une circulation fluide</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

# --- PAGE 3 : GRAFANA LIVE ---
elif page == "Grafana Live":
    c_link, c_info = st.columns([2, 3])
    c_link.markdown(f"Ouvrir en plein écran : [{grafana_url}]({grafana_url})")
    c_info.caption("Connexion locale : utilisateur `admin` / mot de passe `admin_change_me`.")
    components.iframe(grafana_url, height=iframe_height, scrolling=True)

# --- PAGE 4 : GOUVERNANCE ---
elif page == "Gouvernance":
    g1, g2 = st.columns(2, gap="large")
    with g1:
        st.markdown(
            """
            <div class="bento-card">
              <div class="bento-label">Métadonnées & sécurité</div>
              <p><b>Catalogue :</b> <code>metadata/catalog.yaml</code></p>
              <p><b>Données personnelles :</b> aucune PII collectée</p>
              <p><b>Hygiène Git :</b> <code>.env</code> retiré du suivi (<code>fd80364</code>)</p>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with g2:
        st.markdown(
            """
            <div class="bento-card">
              <div class="bento-label">Limites assumées (CDC)</div>
              <p><b>Orchestration :</b> exécution locale via <code>run_pipeline_e2e.py</code> (DAG Airflow prévu POSIX)</p>
              <p><b>Stockage :</b> couches locales + SQLite <code>dashboard.db</code> pour la démo</p>
            </div>
            """,
            unsafe_allow_html=True,
        )