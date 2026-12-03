"""Dashboard Kualitas Udara Indonesia — Observatorium Historis OpenAQ.

Menampilkan 5 komponen utama Minggu 11 + Peta Persebaran Kualitas Udara Indonesia,
seluruhnya membaca output aktual pipeline PySpark & MLlib (tanpa data buatan):
1. Ringkasan KPI PM2.5 per kota
2. Tren PM2.5 per jam (dengan celah eksplisit untuk jam hilang)
3. Heatmap diurnal PM2.5 (jam lokal 00-23 x lokasi)
4. Scatter plot klaster K-Means (Model B: log1p(PM1) vs log1p(UM003))
5. Proporsi klaster per lokasi + profil PM2.5 aktual
6. Peta persebaran kualitas udara Indonesia (3 stasiun OpenAQ)

Visual craft follows unslop principles (CC BY 4.0, Damir Sokolovsky @heydamir).
"""
from __future__ import annotations

from pathlib import Path
import glob
import json
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
DASH_DIR = ROOT / "outputs" / "dashboard"
GEO_PATH = Path(__file__).resolve().parent / "indonesia_geo.json"

# Direction palette: warm mineral observatory + terracotta haze accent (zero AI purple)
BG_CANVAS = "#F7F6F2"
BG_CARD = "#FFFFFF"
BG_RAISED = "#EFEDE7"
INK_PRIMARY = "#1C1917"
INK_SECONDARY = "#57534E"
INK_MUTED = "#78716C"
HAIRLINE = "rgba(28, 25, 23, 0.09)"
GRIDLINE = "rgba(28, 25, 23, 0.07)"

ACCENT_HAZE = "#B4432A"   # Terracotta rust (Elevated / Jakarta / Cluster 0)
SERIES_SLATE = "#3B556E"  # Deep slate (Moderat / Medan)
SERIES_SAGE = "#2D6A5E"   # Muted sage-teal (Rendah / Bali / Cluster 1)

CITY_COLORS = {
    "Jakarta": ACCENT_HAZE,
    "Medan": SERIES_SLATE,
    "Bali": SERIES_SAGE,
}
STATION_META = {
    "Jakarta": {
        "station": "ID-6551345 · WIB",
        "label": "DKI Jakarta",
        "lat": -6.2088,
        "lon": 106.8456,
        "textpos": "bottom left",
    },
    "Medan": {
        "station": "ID-5586536 · WIB",
        "label": "Medan",
        "lat": 3.5952,
        "lon": 98.6722,
        "textpos": "top right",
    },
    "Bali": {
        "station": "ID-6494341 · WITA",
        "label": "Bali (Denpasar)",
        "lat": -8.6705,
        "lon": 115.2126,
        "textpos": "top right",
    },
}
HEATMAP_SCALE = [
    [0.00, "#F3F0E8"],
    [0.25, "#E8D9C5"],
    [0.50, "#DCAB86"],
    [0.75, "#C4623F"],
    [1.00, "#8A2B1A"],
]

st.set_page_config(
    page_title="Observatorium Kualitas Udara Indonesia — OpenAQ",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# Pass 1-9 CSS: 4px spacing scale, IBM Plex Sans + IBM Plex Mono, weights 400-500, quiet hairlines
st.markdown(
    """
    <style>
    @import url('https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500&family=IBM+Plex+Sans:wght@400;500;600&display=swap');

    html, body, [class*="css"] {
        font-family: 'IBM Plex Sans', -apple-system, BlinkMacSystemFont, sans-serif;
        color: #1C1917;
        background-color: #F7F6F2;
    }
    .stApp {
        background-color: #F7F6F2;
    }
    .block-container {
        padding-top: 40px;
        padding-bottom: 48px;
        padding-left: 32px;
        padding-right: 32px;
        max-width: 1440px;
    }
    /* Hide Streamlit default noisy chrome spacing */
    header[data-testid="stHeader"] {
        background-color: rgba(247, 246, 242, 0.92);
        border-bottom: 1px solid rgba(28, 25, 23, 0.08);
    }

    /* Page header */
    .obs-meta {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 12px;
        line-height: 16px;
        font-weight: 400;
        color: #78716C;
        margin-bottom: 8px;
    }
    .obs-title {
        font-size: 32px;
        line-height: 1.15;
        font-weight: 500;
        letter-spacing: -0.015em;
        color: #1C1917;
        margin: 0 0 8px 0;
    }
    .obs-lead {
        font-size: 14px;
        line-height: 20px;
        font-weight: 400;
        color: #57534E;
        max-width: 680px;
        margin: 0 0 20px 0;
    }

    /* Quiet hairline reference bar (replaces loud blue box) */
    .obs-note-bar {
        display: flex;
        flex-wrap: wrap;
        align-items: baseline;
        gap: 8px 16px;
        padding: 12px 16px;
        margin: 12px 0 24px 0;
        background: #FFFFFF;
        border: 1px solid rgba(28, 25, 23, 0.09);
        border-left: 3px solid #B4432A;
        border-radius: 8px;
        font-size: 13px;
        line-height: 20px;
        color: #57534E;
    }
    .obs-note-key {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 12px;
        font-weight: 500;
        color: #1C1917;
    }

    /* Section typography */
    .obs-sec-head {
        display: flex;
        justify-content: space-between;
        align-items: baseline;
        gap: 12px;
        margin: 32px 0 4px 0;
        padding-bottom: 8px;
        border-bottom: 1px solid rgba(28, 25, 23, 0.08);
    }
    .obs-sec-title {
        font-size: 20px;
        line-height: 26px;
        font-weight: 500;
        color: #1C1917;
        margin: 0;
    }
    .obs-sec-tag {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 12px;
        line-height: 16px;
        color: #78716C;
        white-space: nowrap;
        flex-shrink: 0;
    }
    .obs-sec-desc {
        font-size: 13px;
        line-height: 20px;
        color: #57534E;
        margin: 8px 0 16px 0;
    }

    /* KPI Stat Cards: numbers only, tabular-nums, station signature */
    .obs-kpi {
        background: #FFFFFF;
        border: 1px solid rgba(28, 25, 23, 0.09);
        border-radius: 12px;
        padding: 20px 24px;
        box-shadow: 0 1px 2px rgba(28, 25, 23, 0.04);
        transition: border-color 150ms cubic-bezier(0.22, 1, 0.36, 1);
    }
    .obs-kpi:hover {
        border-color: rgba(28, 25, 23, 0.22);
    }
    .obs-kpi-top {
        display: flex;
        justify-content: space-between;
        align-items: center;
        margin-bottom: 16px;
    }
    .obs-kpi-city {
        display: inline-flex;
        align-items: center;
        gap: 8px;
        font-size: 15px;
        line-height: 20px;
        font-weight: 500;
        color: #1C1917;
    }
    .obs-dot {
        width: 8px;
        height: 8px;
        border-radius: 50%;
        display: inline-block;
        flex-shrink: 0;
    }
    .obs-station {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 12px;
        line-height: 16px;
        color: #78716C;
    }
    .obs-kpi-figure {
        font-family: 'IBM Plex Mono', monospace;
        font-variant-numeric: tabular-nums;
        font-size: 32px;
        line-height: 1;
        font-weight: 500;
        color: #1C1917;
        margin-bottom: 12px;
    }
    .obs-kpi-unit {
        font-family: 'IBM Plex Sans', sans-serif;
        font-size: 13px;
        font-weight: 400;
        color: #78716C;
        margin-left: 4px;
    }
    .obs-kpi-meta {
        display: flex;
        justify-content: space-between;
        align-items: baseline;
        padding-top: 12px;
        border-top: 1px solid rgba(28, 25, 23, 0.07);
        font-size: 13px;
        line-height: 18px;
        color: #57534E;
        font-variant-numeric: tabular-nums;
    }
    .obs-kpi-ratio {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 12px;
        font-weight: 500;
    }

    /* Cluster profile strip (quiet instrument readout, replaces blue st.info) */
    .obs-cluster-strip {
        display: grid;
        grid-template-columns: repeat(auto-fit, minmax(260px, 1fr));
        gap: 16px;
        margin-top: 16px;
    }
    .obs-cluster-card {
        background: #FFFFFF;
        border: 1px solid rgba(28, 25, 23, 0.09);
        border-radius: 12px;
        padding: 16px 20px;
    }
    .obs-cluster-head {
        display: flex;
        justify-content: space-between;
        align-items: center;
        margin-bottom: 8px;
    }
    .obs-cluster-name {
        display: inline-flex;
        align-items: center;
        gap: 8px;
        font-size: 14px;
        font-weight: 500;
        color: #1C1917;
    }
    .obs-cluster-count {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 12px;
        color: #78716C;
        font-variant-numeric: tabular-nums;
    }
    .obs-cluster-stats {
        font-family: 'IBM Plex Mono', monospace;
        font-size: 13px;
        line-height: 20px;
        color: #57534E;
        font-variant-numeric: tabular-nums;
    }

    /* Input controls aligned with 8px radius and hairline border */
    div[data-baseweb="select"] > div,
    div[data-testid="stDateInput"] input {
        background-color: #FFFFFF !important;
        border-color: rgba(28, 25, 23, 0.14) !important;
        border-radius: 8px !important;
        font-size: 14px !important;
    }
    label[data-testid="stWidgetLabel"] p {
        font-size: 13px !important;
        font-weight: 500 !important;
        color: #57534E !important;
    }

    /* Footer */
    .obs-footer {
        margin-top: 32px;
        padding-top: 16px;
        border-top: 1px solid rgba(28, 25, 23, 0.08);
        display: flex;
        flex-wrap: wrap;
        justify-content: space-between;
        gap: 8px 24px;
        font-size: 12px;
        line-height: 18px;
        color: #78716C;
    }
    .obs-footer-mono {
        font-family: 'IBM Plex Mono', monospace;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


@st.cache_data
def load_indonesia_polygons() -> list[list[list[float]]]:
    if not GEO_PATH.exists():
        return []
    return json.loads(GEO_PATH.read_text(encoding="utf-8")).get("polygons", [])


def read_spark_csv(folder: Path):
    files = glob.glob(str(folder / "part-*.csv"))
    if not files:
        return None
    return pd.concat([pd.read_csv(f) for f in files], ignore_index=True)


def section_header(title: str, tag: str, description: str) -> None:
    st.markdown(
        f'<div class="obs-sec-head"><div class="obs-sec-title">{title}</div><span class="obs-sec-tag">{tag}</span></div>'
        f'<div class="obs-sec-desc">{description}</div>',
        unsafe_allow_html=True,
    )


def build_cluster_colors(profile_df: pd.DataFrame | None, clustered_df: pd.DataFrame) -> dict[str, str]:
    """Map cluster labels to colors by descending mean PM2.5 so severity colors never flip."""
    if profile_df is not None and not profile_df.empty and {"cluster_label", "mean_pm25"}.issubset(profile_df.columns):
        ordered = profile_df.sort_values("mean_pm25", ascending=False)["cluster_label"].astype(str).tolist()
    else:
        ordered = (
            clustered_df.groupby("cluster_label")["pm25"]
            .mean()
            .sort_values(ascending=False)
            .index.astype(str)
            .tolist()
        )
    if len(ordered) <= 1:
        return {lbl: ACCENT_HAZE for lbl in ordered}
    if len(ordered) == 2:
        palette = [ACCENT_HAZE, SERIES_SAGE]
    else:
        palette = [ACCENT_HAZE] + [SERIES_SLATE] * (len(ordered) - 2) + [SERIES_SAGE]
    return dict(zip(ordered, palette))


hourly = read_spark_csv(DASH_DIR / "hourly")
clustered = read_spark_csv(DASH_DIR / "clustered")
cluster_dist = read_spark_csv(DASH_DIR / "cluster_city_distribution")
cluster_profile = read_spark_csv(DASH_DIR / "cluster_profile")

if hourly is None or clustered is None or cluster_dist is None:
    st.warning(
        "Output belum tersedia. Jalankan 01_ingest_mongodb.py -> 02_process_spark.py -> "
        "03_train_kmeans.py, atau mode cepat tanpa MongoDB: python src/03_train_kmeans.py --source csv"
    )
    st.stop()

CLUSTER_COLORS = build_cluster_colors(cluster_profile, clustered)
CLUSTER_ORDER = list(CLUSTER_COLORS.keys())

for frame in (hourly, clustered):
    frame["timestamp_local"] = pd.to_datetime(frame["timestamp_local"], errors="coerce")
    frame["local_date"] = frame["timestamp_local"].dt.date
    frame["local_hour"] = frame["timestamp_local"].dt.hour

cities = sorted(hourly["city"].dropna().unique().tolist())
min_date, max_date = hourly["local_date"].min(), hourly["local_date"].max()

# ------------------------------------------------------------------
# HEADER & GLOBAL CONTROLS
# ------------------------------------------------------------------
head_left, head_right = st.columns([1.6, 1.0], gap="large")
with head_left:
    st.markdown(
        '<div class="obs-meta">OpenAQ historis · 1–20 Oktober 2026 · PySpark MLlib K-Means (Model B)</div>'
        '<h1 class="obs-title">Kualitas Udara Jakarta, Medan, dan Bali</h1>'
        '<p class="obs-lead">Pemantauan historis konsentrasi PM2.5 per jam dan pengelompokan rezim partikulat lintas tiga stasiun sensor untuk prioritas pengawasan wilayah dan waktu</p>',
        unsafe_allow_html=True,
    )

with head_right:
    st.markdown('<div style="height:20px"></div>', unsafe_allow_html=True)
    f1, f2 = st.columns([1, 1], gap="small")
    with f1:
        selected_city = st.selectbox("Lokasi stasiun", ["Semua kota"] + cities)
    with f2:
        selected_dates = st.date_input(
            "Rentang tanggal",
            value=(min_date, max_date),
            min_value=min_date,
            max_value=max_date,
        )

if isinstance(selected_dates, tuple):
    if len(selected_dates) == 2:
        start_date, end_date = selected_dates
    elif len(selected_dates) == 1:
        start_date = end_date = selected_dates[0]
    else:
        start_date, end_date = min_date, max_date
else:
    start_date = end_date = selected_dates

hourly_view = hourly[(hourly["local_date"] >= start_date) & (hourly["local_date"] <= end_date)].copy()
cluster_view = clustered[(clustered["local_date"] >= start_date) & (clustered["local_date"] <= end_date)].copy()
if selected_city != "Semua kota":
    hourly_view = hourly_view[hourly_view["city"] == selected_city]
    cluster_view = cluster_view[cluster_view["city"] == selected_city]

# Dynamic cluster distribution synced to both city and date filters
if not cluster_view.empty:
    cluster_dist_view = (
        cluster_view.groupby(["city", "prediction", "cluster_label"], as_index=False)
        .size()
        .rename(columns={"size": "observations"})
    )
    city_totals = cluster_dist_view.groupby("city")["observations"].transform("sum")
    cluster_dist_view["percentage"] = (100.0 * cluster_dist_view["observations"] / city_totals).round(2)
    cluster_dist_view = cluster_dist_view.sort_values(["city", "prediction"])
else:
    cluster_dist_view = pd.DataFrame(columns=["city", "prediction", "cluster_label", "observations", "percentage"])

st.markdown(
    '<div class="obs-note-bar">'
    '<span class="obs-note-key">Acuan 55 µg/m³ (PP No. 22/2021)</span>'
    '<span>Baku mutu merujuk rata-rata 24 jam sehingga perbandingan terhadap pengukuran per jam bersifat indikatif. Data bersifat historis, bukan pemantauan real-time, dan stasiun Medan mulai tercatat 11 Oktober 2026.</span>'
    "</div>",
    unsafe_allow_html=True,
)

# ------------------------------------------------------------------
# 1. KPI CARDS PER KOTA (NUMBERS ONLY, TABULAR-NUMS, STATION STAMP)
# ------------------------------------------------------------------
city_summary = (
    hourly_view.dropna(subset=["pm25"])
    .groupby("city")
    .agg(
        median_pm25=("pm25", "median"),
        mean_pm25=("pm25", "mean"),
        pct_above_55=("pm25", lambda s: 100.0 * (s > 55).mean()),
        hourly_observations=("pm25", "count"),
    )
    .reset_index()
)
order_rank = {"Jakarta": 0, "Medan": 1, "Bali": 2}
city_summary["_ord"] = city_summary["city"].map(lambda x: order_rank.get(x, 99))
city_summary = city_summary.sort_values("_ord").drop(columns=["_ord"])

if city_summary.empty:
    st.warning("Tidak ada pengamatan pada filter yang dipilih.")
else:
    cols = st.columns(len(city_summary), gap="medium")
    for col, row in zip(cols, city_summary.to_dict("records")):
        city_name = row["city"]
        meta = STATION_META.get(city_name, {"station": "OpenAQ", "label": city_name})
        dot_color = CITY_COLORS.get(city_name, INK_PRIMARY)
        pct = float(row["pct_above_55"])
        ratio_color = ACCENT_HAZE if pct >= 50 else (SERIES_SLATE if pct >= 20 else SERIES_SAGE)
        with col:
            st.markdown(
                f"""
                <div class="obs-kpi">
                    <div class="obs-kpi-top">
                        <span class="obs-kpi-city"><span class="obs-dot" style="background:{dot_color};"></span>{meta['label']}</span>
                        <span class="obs-station">{meta['station']}</span>
                    </div>
                    <div class="obs-kpi-figure">{row['median_pm25']:.1f}<span class="obs-kpi-unit">µg/m³ median PM2.5</span></div>
                    <div class="obs-kpi-meta">
                        <span class="obs-kpi-ratio" style="color:{ratio_color};">{pct:.1f}% &gt; 55 µg/m³</span>
                        <span>Mean {row['mean_pm25']:.1f} · {int(row['hourly_observations']):,} jam</span>
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )

# ------------------------------------------------------------------
# 2. MAIN HERO CHART: HOURLY PM2.5 TIME SERIES
# ------------------------------------------------------------------
section_header(
    "Tren PM2.5 per jam",
    "Resolusi dapat dipilih · tanpa interpolasi palsu",
    "Pilih agregasi 6 jam untuk kurva tren yang rapi atau aktual per jam untuk melihat jeda sensor OpenAQ secara langsung",
)

ts_mode = st.radio(
    "Tampilan tren",
    ["Rata-rata 6 jam (rapi)", "Aktual per jam (dengan jeda sensor)", "Rata-rata harian (24 jam)"],
    index=0,
    horizontal=True,
    label_visibility="collapsed",
)

ts_valid = hourly_view.dropna(subset=["pm25", "timestamp_local"]).sort_values(["city", "timestamp_local"])
if not ts_valid.empty:
    ts_parts = []
    if ts_mode == "Rata-rata 6 jam (rapi)":
        for city_name, grp in ts_valid.groupby("city"):
            agg = (
                grp.set_index("timestamp_local")["pm25"]
                .resample("6h")
                .mean()
                .reset_index()
            )
            agg["city"] = city_name
            ts_parts.append(agg)
        line_shape = "spline"
        ref_label = " 55 µg/m³ · acuan 24 jam (indikatif) "
    elif ts_mode == "Rata-rata harian (24 jam)":
        for city_name, grp in ts_valid.groupby("city"):
            agg = (
                grp.set_index("timestamp_local")["pm25"]
                .resample("1D")
                .mean()
                .reset_index()
            )
            agg["city"] = city_name
            ts_parts.append(agg)
        line_shape = "spline"
        ref_label = " 55 µg/m³ · baku mutu 24 jam PP No. 22/2021 "
    else:
        for city_name, grp in ts_valid.groupby("city"):
            full_idx = pd.date_range(grp["timestamp_local"].min(), grp["timestamp_local"].max(), freq="1h")
            reindexed = grp.set_index("timestamp_local").reindex(full_idx).rename_axis("timestamp_local").reset_index()
            reindexed["city"] = city_name
            ts_parts.append(reindexed[["timestamp_local", "city", "pm25"]])
        line_shape = "linear"
        ref_label = " 55 µg/m³ · acuan 24 jam (indikatif) "

    ts_plot = pd.concat(ts_parts, ignore_index=True)

    fig_ts = px.line(
        ts_plot,
        x="timestamp_local",
        y="pm25",
        color="city",
        color_discrete_map=CITY_COLORS,
        category_orders={"city": ["Jakarta", "Medan", "Bali"]},
        labels={"timestamp_local": "", "pm25": "PM2.5 (µg/m³)", "city": ""},
        render_mode="svg",
    )
    line_cfg = dict(width=2.0, shape=line_shape)
    if line_shape == "spline":
        line_cfg["smoothing"] = 0.65
    fig_ts.update_traces(
        connectgaps=False,
        line=line_cfg,
        mode="lines+markers" if ts_mode == "Rata-rata harian (24 jam)" else "lines",
        marker=dict(size=5) if ts_mode == "Rata-rata harian (24 jam)" else None,
    )
    fig_ts.for_each_trace(
        lambda tr: tr.update(line=dict(width=2.5 if tr.name == "Jakarta" else 1.9))
    )
    fig_ts.add_hline(
        y=55,
        line_dash="dot",
        line_width=1.5,
        line_color=ACCENT_HAZE,
        annotation_text=ref_label,
        annotation_position="top right",
        annotation_bgcolor="rgba(255, 255, 255, 0.94)",
        annotation_bordercolor="rgba(180, 67, 42, 0.25)",
        annotation_borderwidth=1,
        annotation_borderpad=3,
        annotation_font=dict(family="IBM Plex Mono, monospace", size=11, color=ACCENT_HAZE),
    )
    fig_ts.update_layout(
        paper_bgcolor=BG_CARD,
        plot_bgcolor=BG_CARD,
        height=396,
        margin=dict(l=48, r=24, t=36, b=32),
        font=dict(family="IBM Plex Sans, sans-serif", size=12, color=INK_SECONDARY),
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="left",
            x=0,
            font=dict(size=12, color=INK_PRIMARY),
        ),
        xaxis=dict(
            showgrid=False,
            linecolor=HAIRLINE,
            tickfont=dict(family="IBM Plex Mono, monospace", size=11, color=INK_MUTED),
        ),
        yaxis=dict(
            showgrid=True,
            gridcolor=GRIDLINE,
            zeroline=False,
            title_font=dict(size=12, color=INK_MUTED),
            tickfont=dict(family="IBM Plex Mono, monospace", size=11, color=INK_MUTED),
        ),
        hovermode="x unified",
    )
    st.plotly_chart(fig_ts, use_container_width=True, config={"displayModeBar": False})
else:
    st.warning("Data PM2.5 tidak tersedia untuk filter ini.")

# ------------------------------------------------------------------
# 3. POLLUTION HEATMAP (DIURNAL MATRIX: JAM LOKAL 00-23 X LOKASI)
# ------------------------------------------------------------------
section_header(
    "Pola diurnal PM2.5 menurut jam dan lokasi",
    "Rata-rata per jam lokal (00–23)",
    "Matriks rata-rata konsentrasi PM2.5 (µg/m³) untuk mengidentifikasi jam puncak polusi pada setiap stasiun",
)

heat = hourly_view.dropna(subset=["pm25"]).pivot_table(
    index="city", columns="local_hour", values="pm25", aggfunc="mean"
)
if not heat.empty:
    heat = heat.reindex(columns=range(24))
    ordered_cities = [c for c in ["Jakarta", "Medan", "Bali"] if c in heat.index] + [
        c for c in heat.index if c not in {"Jakarta", "Medan", "Bali"}
    ]
    heat = heat.reindex(index=ordered_cities)

    fig_heat = go.Figure(
        data=go.Heatmap(
            z=heat.values,
            x=[f"{h:02d}" for h in range(24)],
            y=heat.index.tolist(),
            colorscale=HEATMAP_SCALE,
            text=heat.round(0).map(lambda v: f"{int(v)}" if pd.notna(v) else "").values,
            texttemplate="%{text}",
            textfont=dict(family="IBM Plex Mono, monospace", size=11),
            xgap=2,
            ygap=2,
            hovertemplate="Kota: %{y}<br>Jam lokal: %{x}:00<br>Rata-rata PM2.5: %{z:.1f} µg/m³<extra></extra>",
            colorbar=dict(
                title=dict(text="µg/m³", font=dict(family="IBM Plex Mono, monospace", size=11, color=INK_MUTED)),
                tickfont=dict(family="IBM Plex Mono, monospace", size=11, color=INK_MUTED),
                thickness=12,
                outlinewidth=0,
            ),
        )
    )
    fig_heat.update_layout(
        paper_bgcolor=BG_CARD,
        plot_bgcolor=BG_CARD,
        height=252,
        margin=dict(l=72, r=24, t=16, b=36),
        xaxis=dict(
            title=dict(text="Jam lokal", font=dict(size=12, color=INK_MUTED)),
            tickfont=dict(family="IBM Plex Mono, monospace", size=11, color=INK_MUTED),
            side="bottom",
            showgrid=False,
        ),
        yaxis=dict(
            autorange="reversed",
            tickfont=dict(family="IBM Plex Sans, sans-serif", size=13, color=INK_PRIMARY),
            showgrid=False,
        ),
    )
    st.plotly_chart(fig_heat, use_container_width=True, config={"displayModeBar": False})
else:
    st.warning("Belum ada data yang dapat digunakan untuk heatmap.")

# ------------------------------------------------------------------
# 4 & 5. ASYMMETRIC SPLIT: K-MEANS SCATTER (WIDER) + CLUSTER SHARE (NARROWER)
# ------------------------------------------------------------------
col_left, col_right = st.columns([1.35, 1.0], gap="large")

with col_left:
    section_header(
        "Pemisahan klaster K-Means (Model B)",
        "k=2 · log1p(PM1) & log1p(UM003)",
        "Hasil refit full-data PySpark MLlib; warna menunjukkan keanggotaan klaster yang ditafsirkan melalui profil PM2.5",
    )
    if not cluster_view.empty:
        cluster_view["cluster_label"] = cluster_view["cluster_label"].astype(str)
        fig_sc = px.scatter(
            cluster_view,
            x="pm1_log",
            y="um003_log",
            color="cluster_label",
            color_discrete_map=CLUSTER_COLORS,
            category_orders={"cluster_label": CLUSTER_ORDER},
            hover_data={"city": True, "timestamp_local": True, "pm1": ":.1f", "pm25": ":.1f", "um003": ":.0f"},
            labels={"pm1_log": "log1p(PM1)", "um003_log": "log1p(UM003)", "cluster_label": ""},
            opacity=0.76,
        )
        fig_sc.update_traces(marker=dict(size=6, line=dict(width=0)))
        fig_sc.update_layout(
            paper_bgcolor=BG_CARD,
            plot_bgcolor=BG_CARD,
            height=360,
            margin=dict(l=48, r=20, t=32, b=40),
            font=dict(family="IBM Plex Sans, sans-serif", size=12, color=INK_SECONDARY),
            legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0),
            xaxis=dict(
                showgrid=True,
                gridcolor=GRIDLINE,
                zeroline=False,
                tickfont=dict(family="IBM Plex Mono, monospace", size=11, color=INK_MUTED),
            ),
            yaxis=dict(
                showgrid=True,
                gridcolor=GRIDLINE,
                zeroline=False,
                tickfont=dict(family="IBM Plex Mono, monospace", size=11, color=INK_MUTED),
            ),
        )
        st.plotly_chart(fig_sc, use_container_width=True, config={"displayModeBar": False})
    else:
        st.warning("Hasil clustering belum tersedia untuk filter ini.")

with col_right:
    section_header(
        "Proporsi klaster per kota",
        f"n = {len(cluster_view):,} observasi",
        "Persentase keanggotaan Cluster 0 dan Cluster 1 pada rentang tanggal aktif",
    )
    if not cluster_dist_view.empty:
        city_order = [c for c in ["Jakarta", "Medan", "Bali"] if c in cluster_dist_view["city"].unique()]
        fig_bar = px.bar(
            cluster_dist_view,
            y="city",
            x="percentage",
            color="cluster_label",
            color_discrete_map=CLUSTER_COLORS,
            barmode="stack",
            orientation="h",
            category_orders={"city": city_order, "cluster_label": CLUSTER_ORDER},
            custom_data=["observations"],
            labels={"city": "", "percentage": "Proporsi (%)", "cluster_label": ""},
            text="percentage",
        )
        fig_bar.update_traces(
            width=0.52,
            texttemplate="%{text:.1f}% (%{customdata[0]})",
            textposition="inside",
            insidetextanchor="middle",
            textfont=dict(family="IBM Plex Mono, monospace", size=11, color="#FFFFFF"),
        )
        fig_bar.update_layout(
            paper_bgcolor=BG_CARD,
            plot_bgcolor=BG_CARD,
            height=360,
            margin=dict(l=64, r=20, t=32, b=40),
            font=dict(family="IBM Plex Sans, sans-serif", size=12, color=INK_SECONDARY),
            legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0),
            xaxis=dict(
                range=[0, 100],
                showgrid=True,
                gridcolor=GRIDLINE,
                tickfont=dict(family="IBM Plex Mono, monospace", size=11, color=INK_MUTED),
            ),
            yaxis=dict(
                tickfont=dict(family="IBM Plex Sans, sans-serif", size=13, color=INK_PRIMARY),
            ),
        )
        st.plotly_chart(fig_bar, use_container_width=True, config={"displayModeBar": False})
    else:
        st.warning("Distribusi klaster belum tersedia.")

# Quiet instrument readout for actual PM2.5 cluster profiling
if cluster_profile is not None and not cluster_profile.empty:
    sorted_prof = cluster_profile.sort_values("prediction").to_dict("records")
    high_pred = max(sorted_prof, key=lambda r: float(r["mean_pm25"]))["prediction"]
    cards_html = []
    for row in sorted_prof:
        lbl = str(row["cluster_label"])
        c_color = CLUSTER_COLORS.get(lbl, INK_PRIMARY)
        regime = "Rezim polusi lebih tinggi" if row["prediction"] == high_pred else "Rezim polusi lebih rendah"
        cards_html.append(
            f'<div class="obs-cluster-card">'
            f'<div class="obs-cluster-head">'
            f'<span class="obs-cluster-name"><span class="obs-dot" style="background:{c_color};"></span>{lbl} — {regime}</span>'
            f'<span class="obs-cluster-count">n = {int(row["observations"]):,}</span>'
            f'</div>'
            f'<div class="obs-cluster-stats">'
            f'Mean PM2.5 {row["mean_pm25"]:.2f} µg/m³ · Median {row["median_pm25"]:.2f} µg/m³ · Mean PM1 {row["mean_pm1"]:.2f} · Mean UM003 {row["mean_um003"]:,.0f}'
            f'</div>'
            f'</div>'
        )
    st.markdown(
        f'<div class="obs-cluster-strip">{"".join(cards_html)}</div>',
        unsafe_allow_html=True,
    )

# ------------------------------------------------------------------
# 6. PETA PERSEBARAN KUALITAS UDARA INDONESIA (OFFLINE CARTOGRAPHY)
# ------------------------------------------------------------------
section_header(
    "Peta persebaran stasiun di Indonesia",
    "3 situs OpenAQ · koordinat kota",
    "Distribusi spasial median PM2.5 aktual dan dominasi klaster Model B pada tiga lokasi pengamatan",
)

if not city_summary.empty:
    c_share = {}
    if not cluster_dist_view.empty:
        for city_name, grp in cluster_dist_view.groupby("city"):
            c0_pct = float(grp.loc[grp["prediction"] == 0, "percentage"].sum())
            c1_pct = float(grp.loc[grp["prediction"] == 1, "percentage"].sum())
            c_share[city_name] = (c0_pct, c1_pct)

    map_rows = []
    for row in city_summary.to_dict("records"):
        city_name = row["city"]
        if city_name not in STATION_META:
            continue
        meta = STATION_META[city_name]
        pct = float(row["pct_above_55"])
        if pct >= 50:
            status_label, color_hex = "Tinggi (>50% jam > 55 µg/m³)", ACCENT_HAZE
        elif pct >= 20:
            status_label, color_hex = "Moderat (20–50% jam > 55 µg/m³)", SERIES_SLATE
        else:
            status_label, color_hex = "Lebih rendah (<20% jam > 55 µg/m³)", SERIES_SAGE
        c0_pct, c1_pct = c_share.get(city_name, (0.0, 0.0))
        map_rows.append({
            "display_name": meta["label"],
            "station": meta["station"],
            "lat": meta["lat"],
            "lon": meta["lon"],
            "textpos": meta["textpos"],
            "median_pm25": float(row["median_pm25"]),
            "mean_pm25": float(row["mean_pm25"]),
            "pct_above_55": pct,
            "observations": int(row["hourly_observations"]),
            "c0_pct": c0_pct,
            "c1_pct": c1_pct,
            "status": status_label,
            "color": color_hex,
        })

    if map_rows:
        fig_map = go.Figure()

        # Render 100% offline Natural Earth 50m Indonesian archipelago polygons (zero CDN calls)
        polygons = load_indonesia_polygons()
        xs_all, ys_all = [], []
        for poly in polygons:
            xs_all.extend(pt[0] for pt in poly)
            ys_all.extend(pt[1] for pt in poly)
            xs_all.append(None)
            ys_all.append(None)

        fig_map.add_trace(
            go.Scatter(
                x=xs_all,
                y=ys_all,
                mode="lines",
                fill="toself",
                fillcolor="#EAE7DF",
                line=dict(color="#ABA598", width=0.9),
                hoverinfo="skip",
                showlegend=False,
            )
        )

        # Callout offsets placed in clear ocean water (no label-to-ring or island overlap)
        callout_offsets = {
            "DKI Jakarta": (-118, 44),
            "Medan": (118, -28),
            "Bali (Denpasar)": (112, -46),
        }

        for r in map_rows:
            # Quiet concentric hairline ring
            fig_map.add_trace(
                go.Scatter(
                    x=[r["lon"]],
                    y=[r["lat"]],
                    mode="markers",
                    marker=dict(
                        size=20,
                        color="rgba(0,0,0,0)",
                        line=dict(width=1.4, color=r["color"]),
                    ),
                    hoverinfo="skip",
                    showlegend=False,
                )
            )
            # Solid station marker
            fig_map.add_trace(
                go.Scatter(
                    x=[r["lon"]],
                    y=[r["lat"]],
                    mode="markers",
                    name=f"{r['display_name']} · {r['status']}",
                    marker=dict(
                        size=10,
                        color=r["color"],
                        line=dict(width=2, color="#FFFFFF"),
                    ),
                    hovertemplate=(
                        f"<b>{r['display_name']}</b> ({r['station']})<br>"
                        f"Status indikatif: {r['status']}<br>"
                        f"Median PM2.5: {r['median_pm25']:.1f} µg/m³ · Mean: {r['mean_pm25']:.1f} µg/m³<br>"
                        f"Observasi > 55 µg/m³: {r['pct_above_55']:.1f}%<br>"
                        f"Klaster: {r['c0_pct']:.1f}% Cluster 0 | {r['c1_pct']:.1f}% Cluster 1<br>"
                        f"Total tercatat: {r['observations']:,} jam<extra></extra>"
                    ),
                )
            )
            ax, ay = callout_offsets.get(r["display_name"], (90, -30))
            fig_map.add_annotation(
                x=r["lon"],
                y=r["lat"],
                ax=ax,
                ay=ay,
                xref="x",
                yref="y",
                axref="pixel",
                ayref="pixel",
                showarrow=True,
                arrowhead=0,
                arrowwidth=1.1,
                arrowcolor=r["color"],
                align="left",
                bgcolor="rgba(255, 255, 255, 0.96)",
                bordercolor=r["color"],
                borderwidth=1,
                borderpad=6,
                font=dict(family="IBM Plex Mono, monospace", size=11, color=INK_PRIMARY),
                text=(
                    f"<b>{r['display_name']}</b><br>"
                    f"Median {r['median_pm25']:.1f} µg/m³ · {r['c0_pct']:.0f}% C0 / {r['c1_pct']:.0f}% C1"
                ),
            )

        fig_map.update_layout(
            paper_bgcolor=BG_CARD,
            plot_bgcolor=BG_CARD,
            height=410,
            margin=dict(l=12, r=12, t=36, b=12),
            font=dict(family="IBM Plex Sans, sans-serif", size=12, color=INK_SECONDARY),
            legend=dict(
                orientation="h",
                yanchor="bottom",
                y=1.02,
                xanchor="left",
                x=0.01,
                font=dict(size=12, color=INK_PRIMARY),
            ),
            xaxis=dict(
                range=[94.2, 141.6],
                visible=False,
                fixedrange=True,
            ),
            yaxis=dict(
                range=[-11.6, 6.4],
                scaleanchor="x",
                scaleratio=1.0,
                visible=False,
                fixedrange=True,
            ),
        )
        st.plotly_chart(fig_map, use_container_width=True, config={"displayModeBar": False})

# ------------------------------------------------------------------
# FOOTER (DATA ATTRIBUTION & SPATIAL LIMITATION)
# ------------------------------------------------------------------
st.markdown(
    """
    <div class="obs-footer">
        <span>Catatan spasial: titik menandai koordinat tingkat kota dari 3 stasiun OpenAQ (1 stasiun per kota) dan tidak merepresentasikan seluruh Indonesia. Nomor Cluster 0/1 bersifat arbitrer dan selalu ditafsirkan melalui profil PM2.5.</span>
        <span class="obs-footer-mono">Sumber data: OpenAQ (CC BY 4.0) · Mahadata IF25-40402 ITERA · Kelompok 10</span>
    </div>
    """,
    unsafe_allow_html=True,
)
