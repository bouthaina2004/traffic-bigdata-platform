import math
import sqlite3
import sys
from pathlib import Path
import pandas as pd
import pydeck as pdk
import streamlit as st

sys.path.append(str(Path(__file__).resolve().parents[1]))
from serving.metrics_engine import compute_traffic_metrics

st.set_page_config(page_title="CasaPulse — Lambda & Kappa", page_icon="🚦", layout="wide")
DB_PATH = Path("dashboard.db")


def _safe_float(val, default: float) -> float:
    if val is None:
        return default
    try:
        f = float(val)
        return default if math.isnan(f) or math.isinf(f) else f
    except (TypeError, ValueError):
        return default


def _color_for_state(state: str) -> list[int]:
    if state == "SATURATED":
        return [220, 38, 38, 225]
    if state == "MODERATE":
        return [217, 119, 6, 210]
    return [16, 185, 129, 200]


@st.cache_data(ttl=5)
def load_merged_data(arch_mode: str) -> pd.DataFrame:
    if not DB_PATH.exists():
        return pd.DataFrame()

    conn = sqlite3.connect(f"file:{DB_PATH.resolve()}?mode=ro", uri=True)
    try:
        geo = pd.read_sql_query("SELECT * FROM axes_geo", conn)
        batch = pd.read_sql_query("SELECT * FROM gold_batch_axis", conn)
        stream = pd.read_sql_query("SELECT * FROM stream_live_axis", conn)
    finally:
        conn.close()

    if geo.empty:
        return pd.DataFrame()

    # Déduplication / agrégation défensive par axis_id (ex. si gold_batch_axis a > 8 lignes)
    if not batch.empty and "axis_id" in batch.columns:
        batch = batch.drop_duplicates(subset=["axis_id"], keep="last")
    if not stream.empty and "axis_id" in stream.columns:
        stream = stream.drop_duplicates(subset=["axis_id"], keep="last")

    df = (
        geo.merge(batch, on="axis_id", how="left")
        .merge(stream, on="axis_id", how="left", suffixes=("_batch", "_stream"))
    )

    records = []
    for _, r in df.iterrows():
        length_km = _safe_float(r.get("length_km"), 5.0)
        free_s = _safe_float(
            r.get("free_flow_speed_kmh_stream"),
            _safe_float(
                r.get("avg_free_flow_speed_kmh"),
                _safe_float(r.get("free_flow_speed_kmh"), 50.0),
            ),
        )

        has_batch = pd.notna(r.get("avg_current_speed_kmh"))
        has_stream = pd.notna(r.get("current_speed_kmh"))

        batch_s = _safe_float(r.get("avg_current_speed_kmh"), free_s * 0.6)
        stream_s = _safe_float(r.get("current_speed_kmh"), batch_s)

        if arch_mode == "Batch (Gold)":
            eff_speed = batch_s
            src = "batch_gold" if has_batch else "fallback_geo"
        elif arch_mode == "Kappa (Streaming)":
            eff_speed = stream_s
            src = str(r.get("source_mode") or ("kappa_stream" if has_stream else "fallback_batch"))
        else:
            if has_stream and has_batch:
                eff_speed = 0.65 * stream_s + 0.35 * batch_s
                src = "lambda_fused"
            elif has_stream:
                eff_speed = stream_s
                src = "lambda_stream_only"
            elif has_batch:
                eff_speed = batch_s
                src = "lambda_batch_only"
            else:
                eff_speed = free_s * 0.6
                src = "fallback_geo"

        eff_speed = round(max(1.0, eff_speed), 1)
        m = compute_traffic_metrics(eff_speed, free_s, length_km, peak_factor=1.15)

        records.append({
            "axis_id": str(r["axis_id"]),
            "zone": str(r["label"]),
            "lat": _safe_float(r.get("lat"), 33.573),
            "lon": _safe_float(r.get("lon"), -7.62),
            "longueur_km": length_km,
            "vitesse_batch_kmh": round(batch_s, 1),
            "vitesse_stream_kmh": round(stream_s, 1),
            "vitesse_kmh": eff_speed,
            "vitesse_fluide_kmh": round(free_s, 1),
            "congestion_predite": m.predicted_congestion,
            "retard_sec": int(m.delay_seconds),
            "etat": m.traffic_state,
            "score_embouteillage": m.bottleneck_score,
            "source": src,
            "event_ts": str(r.get("event_ts") or "N/A"),
        })

    return pd.DataFrame(records).sort_values("score_embouteillage", ascending=False).reset_index(drop=True)


def _criticality_label(score: float, state: str) -> str:
    if state == "SATURATED" or score >= 65:
        return "CRITIQUE (Rouge)"
    if state == "MODERATE" or score >= 40:
        return "ÉLEVÉE (Ambre)"
    return "FAIBLE (Vert)"


with st.sidebar:
    st.title("🚦 CasaPulse")
    arch_mode = st.radio(
        "Architecture de données",
        ["Lambda (Batch + Streaming)", "Kappa (Streaming)", "Batch (Gold)"],
    )
    follow_selection = st.toggle("KPI du haut suivent la zone sélectionnée", value=True)
    if st.button("🔄 Rafraîchir les données"):
        st.cache_data.clear()
        st.rerun()

st.markdown("## Détection des zones d'embouteillage & prédictions (Lambda / Kappa)")
tab_zones, tab_calc = st.tabs(["🗺️ Zones & Prédictions", "🧮 Calculs & Scénarios"])

with tab_zones:
    df = load_merged_data(arch_mode)
    if df.empty:
        st.error("Initialisez d'abord dashboard.db avec serving/init_serving_db.py.")
    else:
        labels = df["zone"].tolist()
        global_top = df.iloc[0]

        if "selected_zone" not in st.session_state or st.session_state["selected_zone"] not in labels:
            st.session_state["selected_zone"] = str(global_top["zone"])

        ctrl_cols = st.columns([2, 2, 2, 2, 1.5])
        with ctrl_cols[0]:
            chosen_zone = st.selectbox("Zone active", labels, key="selected_zone")
        with ctrl_cols[4]:
            st.markdown("<br>", unsafe_allow_html=True)
            if st.button("⚡ Max critique"):
                st.session_state["selected_zone"] = str(global_top["zone"])
                st.rerun()

        focus_row = df[df["zone"] == chosen_zone].iloc[0]
        kpi_row = focus_row if follow_selection else global_top
        kpi_title = (
            f"Zone sélectionnée ({kpi_row['zone']})"
            if follow_selection
            else f"Zone la plus critique ({kpi_row['zone']})"
        )

        c1, c2, c3, c4 = st.columns(4)
        c1.metric(kpi_title, _criticality_label(float(kpi_row["score_embouteillage"]), str(kpi_row["etat"])))
        c2.metric("Score embouteillage", f"{kpi_row['score_embouteillage']} / 100")
        c3.metric("Congestion prédite", f"{kpi_row['congestion_predite']:.2%}")
        c4.metric("Retard estimé", f"{int(kpi_row['retard_sec'])} s")

        saturated_cnt = int((df["etat"] == "SATURATED").sum())
        moderate_cnt = int((df["etat"] == "MODERATE").sum())
        avg_delay_min = round(float(df["retard_sec"].mean()) / 60.0, 1)
        worst_three = ", ".join(df.head(3)["zone"].tolist())
        st.info(
            f"**Réseau {arch_mode} :** max critique global = **{global_top['zone']}** ({global_top['score_embouteillage']}/100) · "
            f"{saturated_cnt} saturé(s), {moderate_cnt} modéré(s) · Retard moyen : **{avg_delay_min} min** · Top 3 : **{worst_three}**."
        )

        left, right = st.columns([1.25, 1])
        with left:
            st.markdown("### Carte des axes (Casablanca)")
            df_map = df.copy()
            df_map["color"] = df_map["etat"].map(_color_for_state)
            df_map["is_selected"] = df_map["zone"] == chosen_zone
            df_map["radius_m"] = 350 + df_map["score_embouteillage"] * 14
            df_map["line_w"] = df_map["is_selected"].map({True: 80, False: 15})

            layer = pdk.Layer(
                "ScatterplotLayer",
                id="axes_layer",
                data=df_map,
                get_position=["lon", "lat"],
                get_fill_color="color",
                get_radius="radius_m",
                stroked=True,
                get_line_color=[255, 255, 255, 255],
                get_line_width="line_w",
                pickable=True,
                auto_highlight=True,
            )
            view_state = pdk.ViewState(
                latitude=float(focus_row["lat"]),
                longitude=float(focus_row["lon"]),
                zoom=11.0,
            )
            deck = pdk.Deck(
                layers=[layer],
                initial_view_state=view_state,
                tooltip={
                    "text": "{zone}\nÉtat: {etat}\nVitesse: {vitesse_kmh} km/h\nScore: {score_embouteillage}"
                },
            )

            clicked_axis_id = None
            try:
                event = st.pydeck_chart(
                    deck,
                    on_select="rerun",
                    selection_mode="single-object",
                    key="casa_map",
                    use_container_width=True,
                )
                sel = getattr(event, "selection", None) or {}
                if isinstance(sel, dict):
                    objs_map = sel.get("objects", {}) or {}
                    sel_objs = objs_map.get("axes_layer") or objs_map.get("ScatterplotLayer") or []
                    if sel_objs:
                        clicked_axis_id = sel_objs[0].get("axis_id")
                    else:
                        idx_map = sel.get("indices", {}) or {}
                        sel_idx = idx_map.get("axes_layer") or idx_map.get("ScatterplotLayer") or []
                        if sel_idx:
                            clicked_axis_id = str(df_map.iloc[int(sel_idx[0])]["axis_id"])
            except TypeError:
                st.pydeck_chart(deck, use_container_width=True)

            if clicked_axis_id and clicked_axis_id in df["axis_id"].values:
                matched_zone = str(df.loc[df["axis_id"] == clicked_axis_id, "zone"].iloc[0])
                if st.session_state.get("selected_zone") != matched_zone:
                    st.session_state["selected_zone"] = matched_zone
                    st.rerun()

            st.caption("🔴 SATURATED · 🟠 MODERATE · 🟢 FLUID — Bordure blanche = zone active.")

        with right:
            st.markdown("### Classement des zones à risque")
            st.bar_chart(df.set_index("zone")["score_embouteillage"], height=360)

        table_cols = [
            "zone", "etat", "vitesse_kmh", "vitesse_batch_kmh", "vitesse_stream_kmh",
            "congestion_predite", "retard_sec", "score_embouteillage", "source",
        ]
        try:
            tbl_event = st.dataframe(
                df[table_cols],
                use_container_width=True,
                hide_index=True,
                on_select="rerun",
                selection_mode="single-row",
                key="axes_table",
            )
            sel_rows = (
                tbl_event.selection.get("rows", [])
                if tbl_event and getattr(tbl_event, "selection", None)
                else []
            )
            if sel_rows:
                row_zone = str(df.iloc[int(sel_rows[0])]["zone"])
                if st.session_state.get("selected_zone") != row_zone:
                    st.session_state["selected_zone"] = row_zone
                    st.rerun()
        except TypeError:
            st.dataframe(df[table_cols], use_container_width=True, hide_index=True)

        st.divider()
        crit_badge = _criticality_label(float(focus_row["score_embouteillage"]), str(focus_row["etat"]))
        st.markdown(f"#### Fiche & calculs dynamiques — {focus_row['zone']} (`{focus_row['axis_id']}`) · {crit_badge}")

        k1, k2, k3, k4, k5 = st.columns(5)
        k1.metric("Vitesse effective", f"{focus_row['vitesse_kmh']} km/h")
        k2.metric("Vitesse fluide", f"{focus_row['vitesse_fluide_kmh']} km/h")
        k3.metric("Congestion prédite", f"{focus_row['congestion_predite']:.2%}")
        k4.metric("Retard estimé", f"{int(focus_row['retard_sec'])} s")
        k5.metric("Score goulot", f"{focus_row['score_embouteillage']} / 100")

        free_val = float(focus_row["vitesse_fluide_kmh"])
        eff_val = float(focus_row["vitesse_kmh"])
        len_val = float(focus_row["longueur_km"])
        ratio = round(eff_val / max(free_val, 1.0), 4)
        cong_idx = round(max(0.0, min(1.0, 1.0 - ratio)), 4)
        temps_reel_min = round((len_val / max(eff_val, 0.5)) * 60.0, 1)
        temps_fluide_min = round((len_val / max(free_val, 1.0)) * 60.0, 1)

        st.code(
            f"Mode actif          : {arch_mode} ({focus_row['source']})\n"
            f"Dernier event_ts    : {focus_row['event_ts']}\n"
            f"Tronçon / Coords    : {len_val} km ({focus_row['lat']:.4f}, {focus_row['lon']:.4f})\n"
            f"Batch / Stream      : {focus_row['vitesse_batch_kmh']} km/h  |  {focus_row['vitesse_stream_kmh']} km/h\n"
            f"Temps trajet réel   : {temps_reel_min} min  (vs {temps_fluide_min} min en fluide)\n"
            f"Ratio vitesse       : {eff_val} / {free_val} = {ratio}\n"
            f"Indice congestion   : clip(1 - {ratio}, 0, 1) = {cong_idx}\n"
            f"Congestion prédite  : {focus_row['congestion_predite']} (facteur pointe 1.15)\n"
            f"Retard estimé       : {int(focus_row['retard_sec'])} s ({round(focus_row['retard_sec'] / 60.0, 1)} min)\n"
            f"Score goulot        : {focus_row['score_embouteillage']} / 100 -> {crit_badge}",
            language="text",
        )

with tab_calc:
    st.markdown("### Calculateur de prédiction & temps de parcours")
    col1, col2, col3 = st.columns(3)
    free_s = col1.number_input("Vitesse fluide (km/h)", 15.0, 130.0, 60.0)
    curr_s = col2.number_input("Vitesse actuelle / stream (km/h)", 2.0, 130.0, 19.0)
    dist = col3.number_input("Distance tronçon (km)", 0.5, 50.0, 8.0)
    peak = st.slider("Facteur heure de pointe / incident", 0.8, 1.6, 1.2, 0.05)

    res = compute_traffic_metrics(curr_s, free_s, dist, peak_factor=peak)
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("État prévu", res.traffic_state)
    m2.metric("Congestion prédite", f"{res.predicted_congestion:.4f}")
    m3.metric("Retard estimé", f"{res.delay_seconds} s")
    m4.metric("Score goulot", f"{res.bottleneck_score} / 100")