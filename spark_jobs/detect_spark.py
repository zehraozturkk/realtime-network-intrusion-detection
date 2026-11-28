"""
04 – Spark Structured Streaming ile aynı tespit hattı (karşılaştırma motoru)

Flink'teki detect.sql ile birebir aynı mantık:
  Kafka "flows" → JSON → event-time (event_ms) + 2 sn watermark → 1 dk tumbling pencere
  PORT_SCAN : kaynak IP başına 32768 altı farklı port > esik   (HLL ile yaklaşık, bkz. Fark 1)
  DOS       : (kaynak, hedef) başına bağlantı > esik
  → Kafka "alerts_spark" (aynı JSON alanları, engine = "spark")

Fark 1 – Yaklaşık farklı sayım: Structured Streaming'de countDistinct (tam farklı sayım) desteklenmez.
  HyperLogLog kullanılır: (kaynak, hedef) başına hll_sketch_agg, sonra kaynak başına hll_union_agg.
  (approx_count_distinct de HLL'dir ama taslağı birleştirilemez; tek okumalı zincir için birleşebilen
  taslak gerekiyor.) Eşik 500, tarama pencereleri ~900 olduğu için karar değişmez; eşiğe çok yakın
  pencerelerde sonuç Flink'ten farklı olabilir.
Fark 2 – Çıktı garantisi: Spark'ın Kafka sink'i at-least-once'tır. Checkpoint'ten dönüşte son
  mikro-batch yeniden yazılabilir → çift alarm mümkün (toparlanma deneyinde ölçülür).
Fark 3 – Mikro-batch: pencere ancak watermark onu geçtikten SONRAKİ batch'te yazılır; gecikmeye
  ~1–2 trigger aralığı eklenir.

Çalıştırma:
  python spark_jobs/detect_spark.py --paralellik 2 --trigger 1
  python spark_jobs/detect_spark.py --paralellik 4 --trigger 0 --checkpoint checkpoints/spark/deneme \
         --metrik results/spark_progress.jsonl
--metrik: her mikro-batch'in StreamingQueryProgress'i (lastProgress) JSON satırı olarak yazılır
          (inputRowsPerSecond, processedRowsPerSecond, durationMs, Kafka offset gerisi, state boyutu).
"""
import argparse
import json
import os
import signal
import sys
import time

BURADA = os.path.dirname(os.path.abspath(__file__))
PROJE = os.path.dirname(BURADA)

# VS Code / terminal conda ortamını tam aktive etmezse Spark Java'yı bulamaz
if "JAVA_HOME" not in os.environ:
    for aday in [os.path.join(sys.prefix, "lib", "jvm"), sys.prefix]:
        if os.path.exists(os.path.join(aday, "bin", "java")):
            os.environ["JAVA_HOME"] = aday
            break

import pyspark  # noqa: E402
from pyspark.sql import SparkSession, functions as F  # noqa: E402
from pyspark.sql.streaming import StreamingQueryListener  # noqa: E402

SEMA = ("seq BIGINT, event_ms BIGINT, src_ip STRING, dst_ip STRING, dst_port INT, protocol INT, syn INT, "
        "label STRING, is_portscan INT, is_dos INT, ingest_ms BIGINT")


class ProgressYazici(StreamingQueryListener):
    """Her mikro-batch bitince lastProgress'i dosyaya yazar (05 metrik toplayıcı bunu okur)."""

    def __init__(self, yol):
        self.f = open(yol, "a") if yol else None

    def _yaz(self, d):
        if self.f:
            d["wall_ms"] = time.time_ns() // 1_000_000
            self.f.write(json.dumps(d) + "\n")
            self.f.flush()

    def onQueryStarted(self, e):
        self._yaz({"olay": "basladi", "id": str(e.id), "runId": str(e.runId)})

    def onQueryProgress(self, e):
        d = json.loads(e.progress.json)
        d["olay"] = "progress"
        self._yaz(d)

    def onQueryIdle(self, e):
        pass

    def onQueryTerminated(self, e):
        self._yaz({"olay": "bitti", "id": str(e.id), "hata": e.exception})


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--girdi", default="flows")
    p.add_argument("--cikti", default="alerts_spark")
    p.add_argument("--paralellik", type=int, default=2, help="local[n] ve shuffle partition sayısı")
    p.add_argument("--trigger", type=float, default=1.0, help="mikro-batch aralığı (sn); 0 = bekleme yok")
    p.add_argument("--available-now", action="store_true",
                   help="Kafka'da o an ne varsa işle ve dur (throughput deneyi; Flink'in sınırlı kaynağının karşılığı)")
    p.add_argument("--checkpoint", default=os.path.join(PROJE, "checkpoints", "spark", "detect"))
    p.add_argument("--metrik", default=None, help="progress JSONL dosyası")
    p.add_argument("--max-offset", type=int, default=None, help="maxOffsetsPerTrigger (boş = sınırsız)")
    p.add_argument("--baslangic", default="earliest", choices=["earliest", "latest"])
    p.add_argument("--watermark", default="2 seconds")
    a = p.parse_args()

    esik = json.load(open(os.path.join(PROJE, "results", "esikler.json")))
    PORT_ESIK, DOS_ESIK = int(esik["port_scan_distinct_ports"]), int(esik["conn_per_target"])

    n = a.paralellik
    spark = (SparkSession.builder
             .master(f"local[{n}]")
             .appName(f"detect-spark-local[{n}]")
             .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
             .config("spark.sql.shuffle.partitions", str(n))
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.driver.memory", "4g")
             .config("spark.sql.streaming.metricsEnabled", "true")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressYazici(a.metrik))

    kaynak = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", a.bootstrap)
              .option("subscribe", a.girdi)
              .option("startingOffsets", a.baslangic)
              .option("failOnDataLoss", "false"))
    if a.max_offset:
        kaynak = kaynak.option("maxOffsetsPerTrigger", a.max_offset)

    akis = (kaynak.load()
            .select(F.from_json(F.col("value").cast("string"), SEMA).alias("j")).select("j.*")
            .where(F.col("event_ms").isNotNull())
            .withColumn("ts", F.timestamp_millis("event_ms"))
            .withWatermark("ts", a.watermark))

    # Tek okuma için zincirleme iki aşama. Ayrı iki groupBy'ı union ile birleştirmek Kafka kaynağını
    # İKİ KEZ okutur (her dal kendi taramasını yapar, numInputRows iki katı çıkar).
    # 1. aşama (pencere, kaynak, hedef): bağlantı sayısı + hedef portların HLL taslağı
    s1 = (akis.groupBy(F.window("ts", "1 minute").alias("w"), "src_ip", "dst_ip")
          .agg(F.count("*").alias("cnt"),
               F.hll_sketch_agg(F.when(F.col("dst_port") < 32768, F.col("dst_port")), 12).alias("sk"),
               F.sum("is_portscan").alias("ps_n"),
               F.sum("is_dos").alias("dos_n"),
               F.max("ingest_ms").alias("max_ingest_ms"),
               F.max("seq").alias("max_seq")))
    # 2. aşama (pencere, kaynak): taslakların birleşimi → farklı port sayısı (yaklaşık);
    #   eşiği geçen hedefler DOS adayı olarak listelenir
    s2 = (s1.groupBy(F.window(F.window_time("w"), "1 minute").alias("w"), "src_ip")
          .agg(F.hll_sketch_estimate(F.hll_union_agg("sk")).alias("farkli_port"),
               F.sum("cnt").alias("n_flows"),
               F.sum("ps_n").alias("ps_n"),
               F.sum("dos_n").alias("dos_n"),
               F.max("max_ingest_ms").alias("max_ingest_ms"),
               F.max("max_seq").alias("max_seq"),
               F.collect_list(F.when(F.col("cnt") > DOS_ESIK,
                                     F.struct("dst_ip", "cnt", "ps_n", "dos_n", "max_ingest_ms", "max_seq")))
               .alias("dos_list")))

    def alarm(tur, dst, deger, n, ps_n, dos_n, ingest, seq, pay):
        return F.struct(F.lit(tur).alias("alert_type"), dst.cast("string").alias("dst_ip"),
                        deger.cast("long").alias("value"), n.cast("long").alias("n_flows"),
                        (pay / n).cast("double").alias("attack_share"),
                        (ps_n / n).cast("double").alias("portscan_share"),
                        (dos_n / n).cast("double").alias("dos_share"),
                        ingest.cast("long").alias("max_ingest_ms"), seq.cast("long").alias("max_seq"))

    c = F.col
    ps_alarm = F.filter(F.array(alarm("PORT_SCAN", F.lit(None), c("farkli_port"), c("n_flows"), c("ps_n"),
                                      c("dos_n"), c("max_ingest_ms"), c("max_seq"), c("ps_n"))),
                        lambda x: x["value"] > PORT_ESIK)
    dos_alarm = F.transform("dos_list", lambda d: alarm("DOS", d["dst_ip"], d["cnt"], d["cnt"], d["ps_n"],
                                                        d["dos_n"], d["max_ingest_ms"], d["max_seq"], d["dos_n"]))
    alarmlar = (s2.select("w", "src_ip", F.explode(F.concat(ps_alarm, dos_alarm)).alias("a"))
                .select("a.alert_type", "src_ip", "a.dst_ip",
                        F.date_format("w.start", "yyyy-MM-dd HH:mm:ss").alias("window_start"),
                        (F.unix_timestamp("w.start") * 1000).alias("window_start_ms"),
                        "a.value", "a.n_flows", "a.attack_share", "a.portscan_share", "a.dos_share",
                        "a.max_ingest_ms", "a.max_seq", F.lit("spark").alias("engine")))

    yazici = (alarmlar.select(F.to_json(F.struct(*alarmlar.columns)).alias("value"))
              .writeStream.format("kafka")
              .option("kafka.bootstrap.servers", a.bootstrap)
              .option("topic", a.cikti)
              .option("checkpointLocation", a.checkpoint)
              .outputMode("append")
              .queryName("detect_spark"))
    if a.available_now:
        yazici = yazici.trigger(availableNow=True)
    elif a.trigger > 0:
        yazici = yazici.trigger(processingTime=f"{a.trigger} seconds")
    q = yazici.start()
    print(f"[spark] çalışıyor: local[{n}] trigger={a.trigger}s checkpoint={a.checkpoint} "
          f"eşikler port>{PORT_ESIK} dos>{DOS_ESIK}", file=sys.stderr, flush=True)

    # Sinyal işleyicisi sadece bayrak koyar; q.stop() py4j çağrısı sürerken çağrılırsa "reentrant call" hatası olur
    dur = {"x": False}
    signal.signal(signal.SIGTERM, lambda *_: dur.update(x=True))
    signal.signal(signal.SIGINT, lambda *_: dur.update(x=True))
    try:
        while not dur["x"] and q.isActive:
            q.awaitTermination(1)
        if q.isActive:
            print("[spark] durduruluyor...", file=sys.stderr, flush=True)
            q.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
