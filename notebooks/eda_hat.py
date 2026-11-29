"""
EDA hattı (okuma → temizlik → zaman → pencere tablosu) – benchmark için ayrı süreçte çalışır.
Her ölçüm temiz bir süreçte (Spark için temiz bir JVM'de) başladığı için süre ve bellek karşılaştırılabilir.

  python eda_hat.py pandas            <csv_glob> <window>
  python eda_hat.py spark  <n_core>   <csv_glob> <window> [--master spark://host:7077] [--onbellek]

  --master   : verilmezse local[n_core]. Verilirse standalone küme; n_core = toplam çekirdek (spark.cores.max)
  --onbellek : temizlenmiş akış tablosunu cache'ler. Olmadan iki dal (w ve h) CSV'yi İKİ KEZ okur/parse eder.
  --kat k    : veriyi k kez okuyup birleştirir (zayıf ölçekleme: veri ve kaynak birlikte büyür)

Son satırda JSON yazar: {"sure_sn": ..., "pencere_sayisi": ..., "girdi_partition": ...}
"""
import glob
import json
import sys
import time

IHTIYAC = {"Source IP", "Destination IP", "Destination Port", "Timestamp",
           "Flow Bytes/s", "Flow Packets/s", "Label"}


def hat_pandas(csv_glob, window):
    import numpy as np          # küme imajında pandas yok; sadece pandas modunda gerekir
    import pandas as pd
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


def hat_spark(n, csv_glob, window, master=None, onbellek=False, kat=1):
    from pyspark.sql import SparkSession, functions as F
    b = (SparkSession.builder.appName(f"eda-bench-{'kume' if master else 'local'}[{n}]")
         .config("spark.sql.shuffle.partitions", str(4 * n))
         .config("spark.ui.showConsoleProgress", "false"))
    if master:
        # Standalone küme: executor başına 2 çekirdek (worker başına 1 executor), toplam n çekirdek
        b = (b.master(master)
              .config("spark.cores.max", str(n))
              .config("spark.executor.cores", "2")
              .config("spark.executor.memory", "1g")
              .config("spark.driver.memory", "2g"))
    else:
        b = (b.master(f"local[{n}]")
              .config("spark.driver.memory", "8g")
              .config("spark.ui.enabled", "false"))
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    if master:
        # Executor'lar ayağa kalkmadan ölçüme başlama (yoksa ilk task'lar az çekirdekte koşar)
        hedef, bekle = n // 2, time.time()
        # getExecutorMemoryStatus bir Scala Map'i döner (driver dahil) → len() değil .size()
        while s.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1 < hedef and time.time() - bekle < 60:
            time.sleep(0.5)

    bas = time.time()          # JVM açılışı hariç, sadece hat

    def oku_bir():
        r = s.read.option("header", True).option("encoding", "ISO-8859-1").csv(csv_glob)
        return r.toDF(*[c.strip() for c in r.columns])
    # Zayıf ölçekleme: veri k kez okunup birleştirilir → k kat satır, k kat partition, k kat shuffle
    raw = oku_bir()
    for _ in range(kat - 1):
        raw = raw.unionByName(oku_bir())
    girdi_partition = raw.rdd.getNumPartitions()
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
    if onbellek:
        # Aşağıdaki iki dal (w ve h) aynı df'i kullanır. cache olmadan Spark CSV'yi iki kez okur.
        df = df.select("src_ip", "dst_ip", "dst_port", "pencere").cache()
    w = df.groupBy("src_ip", "pencere").agg(
        F.countDistinct(F.when(F.col("dst_port") < 32768, F.col("dst_port"))).alias("farkli_port"),
        F.count("*").alias("baglanti"))
    h = (df.groupBy("src_ip", "pencere", "dst_ip").count()
           .groupBy("src_ip", "pencere").agg(F.max("count").alias("hedef_baglanti")))
    sonuc = w.join(h, ["src_ip", "pencere"]).cache()
    adet = sonuc.count()
    sure = time.time() - bas
    s.stop()
    return adet, sure, girdi_partition


if __name__ == "__main__":
    arg = sys.argv[1:]
    master = None
    if "--master" in arg:
        i = arg.index("--master"); master = arg[i + 1]; del arg[i:i + 2]
    kat = 1
    if "--kat" in arg:
        i = arg.index("--kat"); kat = int(arg[i + 1]); del arg[i:i + 2]
    onbellek = "--onbellek" in arg
    arg = [a for a in arg if a != "--onbellek"]
    mod = arg[0]
    ek = {}
    if mod == "pandas":
        csv_glob, window = arg[1], arg[2]
        bas = time.time()
        adet = hat_pandas(csv_glob, window)
        sure = time.time() - bas
    else:
        n, csv_glob, window = int(arg[1]), arg[2], arg[3]
        adet, sure, ek["girdi_partition"] = hat_spark(n, csv_glob, window, master, onbellek, kat)
        ek["kat"] = kat
    print(json.dumps({"sure_sn": round(sure, 3), "pencere_sayisi": int(adet), **ek}))
