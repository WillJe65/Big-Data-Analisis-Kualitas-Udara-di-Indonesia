import os
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from sklearn.metrics import silhouette_score, adjusted_rand_score

spark = SparkSession.builder.master("local[2]").appName("outlier-check").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

folder = "data"
data = spark.read.csv(folder + "/gabungan.csv", header=True, inferSchema=True)
data = data.dropna(subset=["pm1", "pm25", "um003"])
data = data.withColumn("baris", F.monotonically_increasing_id())
data = data.withColumn("pm1_log", F.log1p("pm1"))
data = data.withColumn("pm25_log", F.log1p("pm25"))
data = data.withColumn("um003_log", F.log1p("um003"))

pdf = data.select("baris", "lokasi", "pm1_log", "pm25_log", "um003_log").toPandas()
FEAT = ["pm1_log", "pm25_log", "um003_log"]

mask_pool = pd.Series(True, index=pdf.index)
for kol in FEAT:
    q1, q3 = pdf[kol].quantile([0.25, 0.75])
    iqr = q3 - q1
    mask_pool &= (pdf[kol] >= q1 - 1.5 * iqr) & (pdf[kol] <= q3 + 1.5 * iqr)

lo, hi = {}, {}
for kol in FEAT:
    t = pdf.groupby("lokasi")[kol].quantile([0.25, 0.75]).unstack()
    iqr = t[0.75] - t[0.25]
    lo[kol] = t[0.25] - 1.5 * iqr
    hi[kol] = t[0.75] + 1.5 * iqr

mask_kota = pd.Series(True, index=pdf.index)
for kol in FEAT:
    mask_kota &= (pdf[kol] >= pdf["lokasi"].map(lo[kol])) & (pdf[kol] <= pdf["lokasi"].map(hi[kol]))

print("baris awal         :", len(pdf))
print("pooled IQR dibuang :", int((~mask_pool).sum()))
print("per kota dibuang   :", int((~mask_kota).sum()))
print()
print("pooled, dibuang per kota :")
print(pdf.loc[~mask_pool, "lokasi"].value_counts().to_string())
print()
print("per kota, dibuang per kota :")
print(pdf.loc[~mask_kota, "lokasi"].value_counts().to_string())
print()

variasi = {
    "asli": pdf["baris"].tolist(),
    "pooled": pdf.loc[mask_pool, "baris"].tolist(),
    "perkota": pdf.loc[mask_kota, "baris"].tolist(),
}

baris_hasil = []
pred_k2 = {}
fitur_map = {}

for nama, ids in variasi.items():
    df = data.filter(F.col("baris").isin(ids))
    assembler = VectorAssembler(inputCols=FEAT, outputCol="fitur")
    scaler = StandardScaler(inputCol="fitur", outputCol="fitur_scaled", withMean=True, withStd=True)
    pipe = Pipeline(stages=[assembler, scaler]).fit(df)
    siap = pipe.transform(df)
    evaluator = ClusteringEvaluator(featuresCol="fitur_scaled", metricName="silhouette")
    for k in range(2, 7):
        model = KMeans(k=k, seed=42, featuresCol="fitur_scaled").fit(siap)
        pred = model.transform(siap)
        nilai = pred.select("baris", "fitur_scaled", "prediction").toPandas()
        sil = silhouette_score([list(v) for v in nilai["fitur_scaled"]],
                               nilai["prediction"].tolist(), metric="euclidean")
        baris_hasil.append({
            "data": nama, "k": k,
            "wssse": round(model.summary.trainingCost, 2),
            "sil_kuadrat": round(evaluator.evaluate(pred), 4),
            "sil_euclidean": round(sil, 4),
        })
        if k == 2:
            pred_k2[nama] = model.transform(siap).select("baris", "lokasi", "prediction", "fitur_scaled").toPandas()
            fitur_map[nama] = nilai.set_index("baris")["fitur_scaled"]

tabel = pd.DataFrame(baris_hasil)
print("=== METRIK ===")
print(tabel.to_string(index=False))
print()

for nama in ["pooled", "perkota"]:
    ids = [x for x in variasi[nama]]
    f = fitur_map["asli"].loc[ids]
    l = pred_k2["asli"].set_index("baris")["prediction"].loc[ids]
    sil_asli_subset = silhouette_score([list(v) for v in f], l.tolist(), metric="euclidean")
    sil_bersih = tabel[(tabel["data"] == nama) & (tabel["k"] == 2)]["sil_euclidean"].iloc[0]
    print(nama, "| sil model asli pada subset:", round(sil_asli_subset, 4),
          "| sil model dilatih ulang:", sil_bersih)
print()

for nama in variasi:
    p = pred_k2[nama]
    print("=== PROFIL", nama, "k=2 ===")
    print(p.groupby("prediction")["prediction"].count().rename("jumlah").to_string())
    print()
    print("=== SILANG", nama, "===")
    print(pd.crosstab(p["prediction"], p["lokasi"]).reindex(columns=["bali", "jakarta", "medan"]).to_string())
    print()

for nama in ["pooled", "perkota"]:
    g = pred_k2["asli"].set_index("baris")[["prediction"]].join(
        pred_k2[nama].set_index("baris")[["prediction"]], how="inner", lsuffix="_asli", rsuffix="_baru")
    print(nama, "| baris:", len(g),
          "| ARI:", round(adjusted_rand_score(g.iloc[:, 0], g.iloc[:, 1]), 4),
          "| pindah:", int((g.iloc[:, 0] != g.iloc[:, 1]).sum()))
    print(pd.crosstab(g.iloc[:, 0], g.iloc[:, 1]).to_string())
    print()

print("=== WSSSE relatif ke k=2 ===")
for nama in variasi:
    d = tabel[tabel["data"] == nama]
    print(nama, [(int(r.k), round(r.wssse / d["wssse"].iloc[0], 3)) for r in d.itertuples()])

spark.stop()
