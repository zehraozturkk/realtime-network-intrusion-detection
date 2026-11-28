"""
EDA hattı (okuma → temizlik → zaman → pencere tablosu) – benchmark için ayrı süreçte çalışır.
Her ölçüm temiz bir süreçte (Spark için temiz bir JVM'de) başladığı için süre ve bellek karşılaştırılabilir.

  python eda_hat.py pandas            <csv_glob> <window>
  python eda_hat.py spark  <n_core>   <csv_glob> <window>

Son satırda JSON yazar: {"sure_sn": ..., "pencere_sayisi": ...}
"""
import glob
import json
import sys
import time

import numpy as np
import pandas as pd

IHTIYAC = {"Source IP", "Destination IP", "Destination Port", "Timestamp",
           "Flow Bytes/s", "Flow Packets/s", "Label"}


def hat_pandas(csv_glob, window):
    parcalar = []
    for f in sorted(glob.glob(csv_glob)):
        d = pd.read_csv(f, encoding="latin-1", usecols=lambda c: c.strip() in IHTIYAC, low_memory=False)
        d.columns = d.columns.str.strip()
        parcalar.append(d)
    d = pd.concat(parcalar, ignore_index=True).dropna(subset=["Label"])
    for c in ["Flow Bytes/s", "Flow Packets/s"]:
        d[c] = pd.to_numeric(d[c], errors="coerce").replace([np.inf, -np.inf], np.nan)
    d["Destination Port"] = pd.to_numeric(d["Destination Port"], errors="coerce")
    d = d.dropna(subset=["Flow Bytes/s", "Flow Packets/s", "Destination Port", "Source IP"])
    d["ts"] = pd.to_datetime(d["Timestamp"].astype(str).str.strip(), dayfirst=True,
                             format="mixed", errors="coerce")
    d = d.dropna(subset=["ts"])
    d.loc[d.ts.dt.hour < 8, "ts"] += pd.Timedelta(hours=12)
    d["pencere"] = d.ts.dt.floor(window)
    d["port_dusuk"] = d["Destination Port"].where(d["Destination Port"] < 32768)
    w = d.groupby(["Source IP", "pencere"]).agg(farkli_port=("port_dusuk", "nunique"),
                                                 baglanti=("Label", "size"))
    h = d.groupby(["Source IP", "pencere", "Destination IP"]).size().groupby(level=[0, 1]).max()
    return len(w.join(h.rename("hedef_baglanti")))


def hat_spark(n, csv_glob, window):
    from pyspark.sql import SparkSession, functions as F
    s = (SparkSession.builder.master(f"local[{n}]").appName(f"eda-bench-local[{n}]")
         .config("spark.driver.memory", "8g")
         .config("spark.sql.shuffle.partitions", str(4 * n))
         .config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    bas = time.time()          # JVM açılışı hariç, sadece hat
    raw = (s.read.option("header", True).option("encoding", "ISO-8859-1").csv(csv_glob))
    raw = raw.toDF(*[c.strip() for c in raw.columns])
    df = (raw.select(F.col("Source IP").alias("src_ip"), F.col("Destination IP").alias("dst_ip"),
                     F.expr("try_cast(`Destination Port` as int)").alias("dst_port"),
                     F.trim("Timestamp").alias("timestamp_raw"),
                     F.expr("try_cast(`Flow Bytes/s` as double)").alias("fb"),
                     F.expr("try_cast(`Flow Packets/s` as double)").alias("fp"),
                     F.trim("Label").alias("label"))
             .where(F.col("label").isNotNull() & (F.col("label") != "")))
    for c in ["fb", "fp"]:
        df = df.where(F.col(c).isNotNull() & ~F.isnan(c) & (F.abs(F.col(c)) != float("inf")))
    df = df.where(F.col("dst_port").isNotNull() & F.col("src_ip").isNotNull())
    ts = F.coalesce(F.expr("try_to_timestamp(timestamp_raw, 'd/M/yyyy H:mm:ss')"),
                    F.expr("try_to_timestamp(timestamp_raw, 'd/M/yyyy H:mm')"))
    df = df.withColumn("ts", ts).where(F.col("ts").isNotNull())
    df = df.withColumn("ts", F.when(F.hour("ts") < 8, F.col("ts") + F.expr("INTERVAL 12 HOURS"))
                              .otherwise(F.col("ts")))
    df = df.withColumn("pencere", F.window("ts", "1 minute" if window == "1min" else "10 seconds").start)
    w = df.groupBy("src_ip", "pencere").agg(
        F.countDistinct(F.when(F.col("dst_port") < 32768, F.col("dst_port"))).alias("farkli_port"),
        F.count("*").alias("baglanti"))
    h = (df.groupBy("src_ip", "pencere", "dst_ip").count()
           .groupBy("src_ip", "pencere").agg(F.max("count").alias("hedef_baglanti")))
    sonuc = w.join(h, ["src_ip", "pencere"]).cache()
    adet = sonuc.count()
    sure = time.time() - bas
    s.stop()
    return adet, sure


if __name__ == "__main__":
    mod = sys.argv[1]
    if mod == "pandas":
        csv_glob, window = sys.argv[2], sys.argv[3]
        bas = time.time()
        adet = hat_pandas(csv_glob, window)
        sure = time.time() - bas
    else:
        n, csv_glob, window = int(sys.argv[2]), sys.argv[3], sys.argv[4]
        adet, sure = hat_spark(n, csv_glob, window)
    print(json.dumps({"sure_sn": round(sure, 3), "pencere_sayisi": int(adet)}))
