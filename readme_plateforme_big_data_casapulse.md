# CasaPulse — Plateforme Big Data de Surveillance et d'Analyse du Trafic à Casablanca

**CasaPulse** est une plateforme d'analyse et de supervision du trafic urbain couvrant **8 axes structurants** de la métropole de Casablanca. Elle combine une voie **Batch** (couche Gold / Parquet synchronisée vers SQLite) et une voie **Streaming** (Apache Kafka sur le topic `traffic.raw.casablanca` avec simulation temps réel et rejeu `kappa_replay`), un moteur de calcul centralisé (`serving/metrics_engine.py`) et une application interactive **Streamlit / PyDeck** accompagnée d'une intégration **Grafana**.

---

## Table des matières

1. [Contexte et Problématique](#1-contexte-et-problématique)
2. [Modes de Restitution (Batch, Kappa, Lambda)](#2-modes-de-restitution-batch-kappa-lambda)
3. [Architecture et Stack Technique](#3-architecture-et-stack-technique)
4. [Schéma de la Base de Serving (`dashboard.db`)](#4-schéma-de-la-base-de-serving-dashboarddb)
5. [Référentiel des 8 Axes de Casablanca](#5-référentiel-des-8-axes-de-casablanca)
6. [Workflow de Bout en Bout](#6-workflow-de-bout-en-bout)
7. [Modélisation Mathématique et Exemple Chiffré](#7-modélisation-mathématique-et-exemple-chiffré)
8. [Extraits de Code Essentiels et Fiabilisation](#8-extraits-de-code-essentiels-et-fiabilisation)
9. [Corrections d'Exploitation](#9-corrections-dexploitation)
10. [Livrables Associés](#10-livrables-associés)
11. [Limites et Perspectives](#11-limites-et-perspectives)

---

## 1. Contexte et Problématique

La mobilité à Casablanca subit de fortes variations spatiales et temporelles (migrations pendulaires vers Anfa, Maârif ou Sidi Maârouf, transit interurbain, corridors côtiers). CasaPulse répond à quatre exigences :

- **Fiabilité historique (Batch)** : agrégats consolidés issus de la couche Gold (Parquet).
- **Réactivité et rejeu (Streaming / Kappa)** : ingestion continue via Kafka et rejeu complet depuis `earliest`.
- **Robustesse du serving** : élimination totale des valeurs `None` / `NaN` lors des jointures entre tables.
- **Exploration dynamique** : synchronisation de la carte PyDeck, du tableau, du sélecteur et des KPI sur n'importe quel axe sélectionné.

---

## 2. Modes de Restitution (Batch, Kappa, Lambda)

| Mode | Source primaire | Latence | Stabilité | Usage recommandé |
| :--- | :--- | :--- | :--- | :--- |
| **Batch (Gold)** | `gold_batch_axis` | Lot / faible fréquence | Très élevée | Bilans et planification |
| **Kappa (Streaming)** | `stream_live_axis` | Temps réel / rejeu Kafka | Sensible aux pics | Alertes et incidents actifs |
| **Lambda (Fusionné)** | `0.65 * stream + 0.35 * batch` | Temps réel stabilisé | Équilibrée | Pilotage opérationnel |

---

## 3. Architecture et Stack Technique

- **Ingestion & Streaming** : Apache Kafka (broker `localhost:9092`, topic `traffic.raw.casablanca`), Docker.
- **Traitement & Lakehouse** : PySpark, couches Bronze / Silver / Gold au format Parquet.
- **Couche de Serving** : SQLite (`dashboard.db`), ouverte en lecture seule (`mode=ro`, `uri=True`) côté interface Streamlit.
- **Moteur de calcul** : `serving/metrics_engine.py` (source unique partagée).
- **Synchronisation Batch** : `serving/sync_batch_from_gold.py` (avec repli sur valeurs de référence).
- **Processeur Streaming** : `streaming/traffic_stream_processor.py` (`--simulate`, `kappa_live`, `--replay`).
- **Visualisation** : Streamlit (`app/streamlit_app.py`), carte interactive PyDeck, Grafana.

---

## 4. Schéma de la Base de Serving (`dashboard.db`)

| Table | Clé primaire | Colonnes principales |
| :--- | :--- | :--- |
| `axes_geo` | `axis_id` | `label`, `lat`, `lon`, `free_flow_speed_kmh`, `length_km` |
| `gold_batch_axis` | `axis_id` | `avg_current_speed_kmh`, `avg_free_flow_speed_kmh`, `sample_count` |
| `stream_live_axis` | `axis_id` | `current_speed_kmh`, `free_flow_speed_kmh`, `source_mode`, `event_ts` |

---

## 5. Référentiel des 8 Axes de Casablanca

| Identifiant (`axis_id`) | Axe / Corridor | Coordonnées (`lat`, `lon`) | Vitesse fluide ($v_{\text{fluide}}$) | Longueur ($L$) |
| :--- | :--- | :--- | :---: | :---: |
| `bd_anfa_casablanca` | Bd d'Anfa | `33.5898, -7.6326` | `45.0 km/h` | `6.0 km` |
| `autoroute_aeroport_casa` | Autoroute Aéroport | `33.4370, -7.6010` | `90.0 km/h` | `14.0 km` |
| `corniche_ain_diab` | Corniche Aïn Diab | `33.5912, -7.6695` | `50.0 km/h` | `5.5 km` |
| `bd_al_qods_ain_chock` | Bd Al Qods (Aïn Chock) | `33.5415, -7.6240` | `60.0 km/h` | `7.5 km` |
| `bd_zerktouni` | Bd Zerktouni | `33.5840, -7.6270` | `45.0 km/h` | `5.2 km` |
| `bd_mohammed_vi` | Bd Mohammed VI | `33.5750, -7.5950` | `50.0 km/h` | `8.0 km` |
| `sidi_maarouf_rocade` | Sidi Maârouf / Rocade | `33.5370, -7.6520` | `70.0 km/h` | `6.8 km` |
| `autoroute_rabat_ain_sebaa` | Autoroute Rabat (Aïn Sebaâ) | `33.6120, -7.5520` | `90.0 km/h` | `9.5 km` |

---

## 6. Workflow de Bout en Bout

Exécution séquentielle sous PowerShell (environnement virtuel `.venv` activé) :

```powershell
python serving\init_serving_db.py
python serving\sync_batch_from_gold.py
python streaming\traffic_stream_processor.py --simulate --mode lambda_stream --iterations 2 --sleep 1
python streaming\traffic_stream_processor.py --replay --mode kappa_replay
streamlit run app\streamlit_app.py --server.port 8502
```

Contrôle rapide d'intégrité SQLite :

```powershell
python -c "import sqlite3; c=sqlite3.connect('dashboard.db'); print('GEO:', len(c.execute('SELECT * FROM axes_geo').fetchall())); print('BATCH:', len(c.execute('SELECT * FROM gold_batch_axis').fetchall())); print('STREAM:', len(c.execute('SELECT * FROM stream_live_axis').fetchall()))"
```

---

## 7. Modélisation Mathématique et Exemple Chiffré

Pour un tronçon de longueur $L$ (km), de vitesse fluide $v_{\text{fluide}}$ (km/h), de vitesse effective $v_{\text{eff}}$ (km/h) et de facteur de pointe $f_{\text{pointe}}$ (par défaut `1.15`) :

- Ratio de vitesse : $r = \frac{v_{\text{eff}}}{\max(v_{\text{fluide}}, 1)}$
- Indice de congestion : $I_{\text{cong}} = \operatorname{clip}(1 - r, 0, 1)$
- Congestion prédite : $C_{\text{pred}} = \operatorname{clip}(I_{\text{cong}} \cdot f_{\text{pointe}}, 0, 1)$
- Retard estimé (secondes) : $\Delta t_{\text{sec}} = \max\!\left(0, \operatorname{round}\!\left(3600 \cdot L \cdot \left(\frac{1}{v_{\text{eff}}} - \frac{1}{v_{\text{fluide}}}\right)\right)\right)$
- Fusion Lambda : $v_{\text{lambda}} = 0.65\,v_{\text{stream}} + 0.35\,v_{\text{batch}}$

**Exemple — Bd d'Anfa** ($L = 6.0\text{ km}$, $v_{\text{fluide}} = 45.0\text{ km/h}$, $v_{\text{eff}} = 15.9\text{ km/h}$) :
- $r \approx 0.3533$, $I_{\text{cong}} \approx 0.6467$
- $\Delta t_{\text{sec}} \approx 878\text{ s}$ ($\approx 14.6\text{ min}$)

---

## 8. Extraits de Code Essentiels et Fiabilisation

### Garde-fou numérique (`app/streamlit_app.py`)

```python
def _safe_float(val, default: float) -> float:
    if val is None:
        return default
    try:
        f = float(val)
        return default if math.isnan(f) or math.isinf(f) else f
    except (TypeError, ValueError):
        return default
```

### Profils de vitesse par typologie (`streaming/traffic_stream_processor.py`)

```python
def _speed_ratio_for_axis(axis_id: str) -> float:
    aid = axis_id.lower()
    if "anfa" in aid or "zerktouni" in aid:
        return 0.35
    if "mohammed_vi" in aid or "qods" in aid:
        return 0.45
    if "maarouf" in aid or "aeroport" in aid:
        return 0.58
    if "rabat" in aid:
        return 0.68
    return 0.82
```

---

## 9. Corrections d'Exploitation

- **Élimination des `None` / `NaN`** : sécurisation de la jointure gauche (`axes_geo` / `gold_batch_axis` / `stream_live_axis`) via `_safe_float` et contrôles `pd.notna`.
- **Sélection dynamique de zone** : les KPI de tête, la carte PyDeck, le tableau et la fiche de calculs suivent la zone active (`focus_row`), avec bouton *Max critique*.
- **Hygiène du dépôt** : suppression du doublon `serving/traffic_stream_processor.py` au profit de `streaming/traffic_stream_processor.py`.
- **Ports et interruptions** : repli sur le port `8502` si `8501` est occupé, arrêt propre du consommateur Kafka sur `Ctrl+C`.

---

## 10. Livrables Associés

- **Rapport technique LaTeX (Overleaf / `pdfLaTeX`)** : `casapulse_rapport_overleaf.tex`
- **Présentation de soutenance** : `casapulse_presentation.html` / `ppt.pptx`

---

## 11. Limites et Perspectives

- **Limites actuelles** : stockage SQLite local adapté à une démonstration mono-poste, simulation multi-profils en l'absence de capteurs physiques continus, sélection WebGL dépendante de la version Streamlit.
- **Perspectives** : ajout d'un `--idle-timeout` pour automatiser le rejeu Kafka, classe `Deserializer` dédiée, migration vers PostgreSQL / TimescaleDB, ingestion multi-sources et alertes seuillées dans Grafana.