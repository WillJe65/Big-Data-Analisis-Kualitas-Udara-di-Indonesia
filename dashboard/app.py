"""Dashboard Kualitas Udara Indonesia — 5 Komponen Utama Minggu 11.

Menampilkan tepat lima komponen utama dari output pipeline aktual:
1. KPI Cards per kota (Median PM2.5, % > 55 µg/m³ indikatif, jumlah observasi)
2. Hourly PM2.5 Time Series (gap observasi hilang ditampilkan terputus)
3. Pollution Heatmap berdasarkan jam lokal (0-23) dan lokasi
4. K-Means Scatter Plot (Model B: log1p(PM1) vs log1p(UM003))
5. Cluster Distribution per City (proporsi klaster + interpretasi profil PM2.5)
"""
from __future__ import annotations

from pathlib import Path
import glob
import pandas as pd
import plotly.express as px
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
DASH_DIR = ROOT / "outputs" / "dashboard"

CITY_COLORS = {
    "Jakarta": "#b91c1c",
    "Medan": "#1d4ed8",
    "Bali": "#0f766e",
}
CLUSTER_COLORS = {
    "Cluster 0": "#6d28d9",
    "Cluster 1": "#0f766e",
}

st.set_page_config(
    page_title="Indonesia Air Quality Monitoring & Clustering Dashboard",
    page_icon="🌫️",
    layout="wide",
)

st.markdown(
    """
    <style>
    .block-container { padding-top: 2.8rem; padding-bottom: 2rem; max-width: 1320px; }
    .aq-header-badge {
        display: inline-block; padding: 3px 10px; border-radius: 999px;
        background: #e6f4f1; color: #0f766e; font-size: 0.78rem; font-weight: 600;
        letter-spacing: 0.03em; margin-bottom: 0.35rem;
    }
    .aq-banner {
        background: #eef6ff; border: 1px solid #bfdbfe; border-radius: 10px;
        padding: 0.65rem 1rem; color: #1e3a8a; font-size: 0.88rem; margin: 0.5rem 0 1rem 0;
    }
    .aq-kpi-card {
        background: #ffffff; border: 1px solid #e2e8f0; border-radius: 12px;
        padding: 1rem 1.15rem; box-shadow: 0 1px 3px rgba(15, 23, 42, 0.05);
    }
    .aq-kpi-city { font-size: 0.95rem; font-weight: 700; color: #0f172a; margin-bottom: 0.25rem; }
    .aq-kpi-val { font-size: 2rem; font-weight: 800; color: #0f172a; line-height: 1.15; }
    .aq-kpi-unit { font-size: 0.88rem; font-weight: 500; color: #64748b; }
    .aq-kpi-sub { font-size: 0.82rem; color: #475569; margin-top: 0.45rem; }
    .aq-pill-high { display:inline-block; background:#fee2e2; color:#991b1b; padding:2px 8px; border-radius:6px; font-weight:600; font-size:0.78rem; }
    .aq-pill-mid  { display:inline-block; background:#dbeafe; color:#1e40af; padding:2px 8px; border-radius:6px; font-weight:600; font-size:0.78rem; }
    .aq-pill-low  { display:inline-block; background:#ccfbf1; color:#115e59; padding:2px 8px; border-radius:6px; font-weight:600; font-size:0.78rem; }
    .aq-section-note { font-size: 0.84rem; color: #475569; margin-top: -0.45rem; margin-bottom: 0.6rem; }
    </style>
    """,
    unsafe_allow_html=True,
)


def read_spark_csv(folder: Path):
    files = glob.glob(str(folder / "part-*.csv"))
    if not files:
        return None
    return pd.concat([pd.read_csv(f) for f in files], ignore_index=True)


hourly = read_spark_csv(DASH_DIR / "hourly")
clustered = read_spark_csv(DASH_DIR / "clustered")
cluster_dist = read_spark_csv(DASH_DIR / "cluster_city_distribution")
cluster_profile = read_spark_csv(DASH_DIR / "cluster_profile")

if hourly is None or clustered is None or cluster_dist is None:
    st.warning("Output belum tersedia. Jalankan 01_ingest_mongodb.py, 02_process_spark.py, lalu 03_train_kmeans.py.")
    st.stop()

for frame in (hourly, clustered):
    frame["timestamp_local"] = pd.to_datetime(frame["timestamp_local"], errors="coerce")
    frame["local_date"] = frame["timestamp_local"].dt.date
    frame["local_hour"] = frame["timestamp_local"].dt.hour

cities = sorted(hourly["city"].dropna().unique().tolist())
min_date, max_date = hourly["local_date"].min(), hourly["local_date"].max()

# Header & global filters
st.markdown(
    '<div class="aq-header-badge">ITERA MAHADATA IF25-40402 · KELOMPOK 10 · PYSPARK MLLIB K=2</div>',
    unsafe_allow_html=True,
)
st.title("Dashboard Kualitas Udara Indonesia")
st.caption("Analisis historis data OpenAQ (Jakarta, Bali, dan Medan) · bukan sistem pemantauan real-time")

c1, c2 = st.columns([1, 1])
with c1:
    selected_city = st.selectbox("Filter Lokasi", ["Semua Kota"] + cities)
with c2:
    selected_dates = st.date_input(
        "Filter Rentang Tanggal",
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
if selected_city != "Semua Kota":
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
    '<div class="aq-banner">'
    "<strong>Catatan Interpretasi Baku Mutu:</strong> Data bersifat historis OpenAQ (1–20 Oktober 2026; Medan mulai 11 Oktober). "
    "Ambang <strong>55 µg/m³</strong> (PP No. 22/2021) adalah acuan <strong>rata-rata 24 jam</strong>, sehingga perbandingan pada data per jam bersifat <strong>indikatif</strong>, bukan penetapan pelanggaran baku mutu."
    "</div>",
    unsafe_allow_html=True,
)

# ------------------------------------------------------------------
# KOMPONEN 1: KPI CARDS PER KOTA
# ------------------------------------------------------------------
st.subheader("1. Ringkasan KPI PM2.5 per Kota")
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
# Sort in consistent presentation order (Jakarta, Medan, Bali) when present
order_rank = {"Jakarta": 0, "Medan": 1, "Bali": 2}
city_summary["_ord"] = city_summary["city"].map(lambda x: order_rank.get(x, 99))
city_summary = city_summary.sort_values("_ord").drop(columns=["_ord"])

if city_summary.empty:
    st.info("Tidak ada pengamatan pada filter yang dipilih.")
else:
    cols = st.columns(len(city_summary))
    for col, row in zip(cols, city_summary.to_dict("records")):
        pct = row["pct_above_55"]
        pill_cls = "aq-pill-high" if pct >= 50 else ("aq-pill-mid" if pct >= 20 else "aq-pill-low")
        dot_color = CITY_COLORS.get(row["city"], "#334155")
        with col:
            st.markdown(
                f"""
                <div class="aq-kpi-card">
                    <div class="aq-kpi-city"><span style="color:{dot_color};">●</span> {row['city']}</div>
                    <div class="aq-kpi-val">{row['median_pm25']:.1f} <span class="aq-kpi-unit">µg/m³ (Median PM2.5)</span></div>
                    <div class="aq-kpi-sub">
                        <span class="{pill_cls}">{pct:.1f}% observasi &gt; 55 µg/m³ (indikatif)</span><br/>
                        Mean: {row['mean_pm25']:.1f} µg/m³ · {int(row['hourly_observations']):,} jam tercatat
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )

st.markdown("<div style='height:0.8rem'></div>", unsafe_allow_html=True)

# ------------------------------------------------------------------
# KOMPONEN 2: HOURLY PM2.5 TIME SERIES
# ------------------------------------------------------------------
st.subheader("2. Tren PM2.5 per Jam")
st.markdown(
    '<div class="aq-section-note">Fluktuasi konsentrasi PM2.5 per jam lokal dengan garis acuan indikatif 55 µg/m³. Jam yang tidak memiliki pengukuran ditampilkan sebagai celah (garis terputus).</div>',
    unsafe_allow_html=True,
)
ts_valid = hourly_view.dropna(subset=["pm25", "timestamp_local"]).sort_values(["city", "timestamp_local"])
if not ts_valid.empty:
    ts_parts = []
    for city_name, grp in ts_valid.groupby("city"):
        full_idx = pd.date_range(grp["timestamp_local"].min(), grp["timestamp_local"].max(), freq="1h")
        reindexed = grp.set_index("timestamp_local").reindex(full_idx).rename_axis("timestamp_local").reset_index()
        reindexed["city"] = city_name
        ts_parts.append(reindexed[["timestamp_local", "city", "pm25"]])
    ts_plot = pd.concat(ts_parts, ignore_index=True)

    fig_ts = px.line(
        ts_plot,
        x="timestamp_local",
        y="pm25",
        color="city",
        color_discrete_map=CITY_COLORS,
        labels={"timestamp_local": "Waktu Lokal", "pm25": "PM2.5 (µg/m³)", "city": "Kota"},
    )
    fig_ts.update_traces(connectgaps=False, line=dict(width=2.2))
    fig_ts.add_hline(
        y=55,
        line_dash="dash",
        line_color="#dc2626",
        annotation_text="55 µg/m³ (acuan 24 jam · indikatif)",
        annotation_position="top right",
    )
    fig_ts.update_layout(
        template="plotly_white",
        height=380,
        margin=dict(l=20, r=20, t=25, b=20),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
    )
    st.plotly_chart(fig_ts, use_container_width=True)
else:
    st.info("Data PM2.5 tidak tersedia untuk filter ini.")

# ------------------------------------------------------------------
# KOMPONEN 3: POLLUTION HEATMAP (JAM X LOKASI)
# ------------------------------------------------------------------
st.subheader("3. Heatmap PM2.5 Berdasarkan Jam dan Lokasi")
st.markdown(
    '<div class="aq-section-note">Rata-rata konsentrasi PM2.5 (µg/m³) pada setiap jam lokal (00–23) untuk mengidentifikasi pola diurnal dan jam puncak polusi.</div>',
    unsafe_allow_html=True,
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
    fig_heat = px.imshow(
        heat,
        aspect="auto",
        color_continuous_scale="YlOrRd",
        text_auto=".0f",
        labels={"x": "Jam Lokal (00–23)", "y": "Kota", "color": "Rata-rata PM2.5 (µg/m³)"},
    )
    fig_heat.update_xaxes(tickmode="linear", dtick=1)
    fig_heat.update_layout(
        template="plotly_white",
        height=290,
        margin=dict(l=20, r=20, t=20, b=20),
    )
    st.plotly_chart(fig_heat, use_container_width=True)
else:
    st.info("Belum ada data yang dapat digunakan untuk heatmap.")

# ------------------------------------------------------------------
# KOMPONEN 4 & 5 BERDAMPINGAN: K-MEANS SCATTER & CLUSTER DISTRIBUTION
# ------------------------------------------------------------------
col_left, col_right = st.columns([1.15, 1.0], gap="large")

with col_left:
    st.subheader("4. Visualisasi Klaster K-Means (Model B)")
    st.markdown(
        '<div class="aq-section-note">Model baseline Skenario B (k=2) menggunakan fitur log1p(PM1) dan log1p(UM003) dengan StandardScaler pada PySpark MLlib.</div>',
        unsafe_allow_html=True,
    )
    if not cluster_view.empty:
        cluster_view["cluster_label"] = cluster_view["cluster_label"].astype(str)
        fig_sc = px.scatter(
            cluster_view,
            x="pm1_log",
            y="um003_log",
            color="cluster_label",
            color_discrete_map=CLUSTER_COLORS,
            hover_data={"city": True, "timestamp_local": True, "pm1": ":.1f", "pm25": ":.1f", "um003": ":.0f"},
            labels={"pm1_log": "log1p(PM1)", "um003_log": "log1p(UM003)", "cluster_label": "Klaster"},
            opacity=0.78,
        )
        fig_sc.update_layout(
            template="plotly_white",
            height=390,
            margin=dict(l=20, r=20, t=20, b=20),
            legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        )
        st.plotly_chart(fig_sc, use_container_width=True)
    else:
        st.info("Hasil clustering belum tersedia untuk filter ini.")

with col_right:
    st.subheader("5. Proporsi Klaster per Lokasi")
    st.markdown(
        '<div class="aq-section-note">Distribusi persentase keanggotaan Cluster 0 dan Cluster 1 pada tiap kota sesuai filter aktif.</div>',
        unsafe_allow_html=True,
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
            category_orders={"city": city_order, "cluster_label": ["Cluster 0", "Cluster 1"]},
            custom_data=["observations"],
            labels={"city": "Kota", "percentage": "Proporsi (%)", "cluster_label": "Klaster"},
            text="percentage",
        )
        fig_bar.update_traces(
            texttemplate="%{text:.1f}% (n=%{customdata[0]})",
            textposition="inside",
            insidetextanchor="middle",
        )
        fig_bar.update_layout(
            template="plotly_white",
            height=390,
            xaxis=dict(range=[0, 100], title="Proporsi (%)"),
            margin=dict(l=20, r=20, t=20, b=20),
            legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        )
        st.plotly_chart(fig_bar, use_container_width=True)
    else:
        st.info("Distribusi klaster belum tersedia.")

# Cluster interpretation footnote based strictly on actual PM2.5 profiles
if cluster_profile is not None and not cluster_profile.empty:
    profile_parts = [
        f"**{row['cluster_label']}**: mean PM2.5 = **{row['mean_pm25']:.2f} µg/m³** "
        f"(median {row['median_pm25']:.2f} µg/m³, n={int(row['observations']):,})"
        for row in cluster_profile.sort_values("prediction").to_dict("records")
    ]
    st.info(
        "Interpretasi klaster berdasarkan profil PM2.5 aktual (nomor Cluster 0/1 tidak otomatis berarti rendah/tinggi) — "
        + " | ".join(profile_parts)
    )
else:
    st.info("Interpretasi klaster dilakukan dengan membandingkan profil PM2.5. Nomor Cluster 0/1 bukan urutan tingkat polusi.")
