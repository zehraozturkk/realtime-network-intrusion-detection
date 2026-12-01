"""
04 – Spark Structured Streaming ile aynı tespit hattı (karşılaştırma motoru)

Flink'teki detect_ml.sql ile aynı mantık:
  Kafka "flows" → JSON → event-time (event_ms) + 2 sn watermark → 1 dk tumbling pencere
  → (kaynak IP, dakika) başına 18 davranış özelliği
  → diskteki MLlib PipelineModel (models/dos_lr, models/portscan_lr) ile olasılık
  → olasılık ≥ eşik (results/ml_model.json) → alarm
  → Kafka "alerts_spark" (Flink'le aynı JSON alanları, engine = "spark-ml")

Fark 1 – Yaklaşık farklı sayım: Structured Streaming'de countDistinct (tam farklı sayım) desteklenmez.
  Farklı port ve farklı kaynak port sayıları HyperLogLog ile hesaplanır: (kaynak, hedef) başına hll_sketch_agg,
  sonra kaynak başına hll_union_agg. (approx_count_distinct de HLL'dir ama taslağı birleştirilemez; tek okumalı
  zincir için birleşebilen taslak gerekiyor.) Saldırı segmentinde Flink ile aynı pencerelerde alarm çıkıyor;
  iki pencerede olasılık binde 1 farklı, karar değişmiyor.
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
        "label STRING, is_portscan INT, is_dos INT, ingest_ms BIGINT, "
        # ML özellikleri için akış kolonları
        "src_port INT, sure_sn DOUBLE, iat_sn DOUBLE, fwd_paket DOUBLE, bwd_paket DOUBLE, fwd_bayt DOUBLE, "
        "bwd_bayt DOUBLE, paket_boyu DOUBLE, rst INT, fin INT")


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
    p.add_argument("--paralellik", type=int, default=2, help="çekirdek sayısı ve shuffle partition sayısı")
    p.add_argument("--master", default=None,
                   help="spark://spark-master:7077 = Docker'daki Spark kümesi (spark-submit ile, jar'lar --jars'tan); "
                        "boş = bu makinede local[paralellik]")
    p.add_argument("--trigger", type=float, default=1.0, help="mikro-batch aralığı (sn); 0 = bekleme yok")
    p.add_argument("--available-now", action="store_true",
                   help="Kafka'da o an ne varsa işle ve dur (throughput deneyi; Flink'in sınırlı kaynağının karşılığı)")
    p.add_argument("--checkpoint", default=os.path.join(PROJE, "checkpoints", "spark", "detect"))
    p.add_argument("--metrik", default=None, help="progress JSONL dosyası")
    p.add_argument("--max-offset", type=int, default=None, help="maxOffsetsPerTrigger (boş = sınırsız)")
    p.add_argument("--baslangic", default="earliest", choices=["earliest", "latest"])
    p.add_argument("--watermark", default="2 seconds")
    a = p.parse_args()

    n = a.paralellik
    kume = bool(a.master and a.master.startswith("spark://"))
    b = SparkSession.builder.master(a.master if kume else f"local[{n}]")
    if kume:
        # Çekirdek ve executor ayarları spark-submit'ten gelir (koşucu: spark.cores.max = paralellik)
        b = b.appName(f"detect-spark-kume-p{n}-ml")
    else:
        b = (b.appName(f"detect-spark-local[{n}]-ml")
              .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
              .config("spark.driver.memory", "4g"))
    spark = (b
             .config("spark.sql.shuffle.partitions", str(n))
             .config("spark.sql.session.timeZone", "UTC")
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

    alarmlar = ml_alarmlari(akis)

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
    print(f"[spark] çalışıyor: {a.master or f'local[{n}]'} p={n} trigger={a.trigger}s checkpoint={a.checkpoint} tespit=ml",
          file=sys.stderr, flush=True)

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


def ml_alarmlari(akis):
    """Lojistik regresyon: Flink'teki detect_ml.sql ile aynı 18 özellik, aynı eğitilmiş model.
    Model diskten yüklenir (models/dos_lr, models/portscan_lr: Spark MLlib PipelineModel, ml_model_disa_aktar.py kaydeder).
    Karar eşiği modelin parçası değil, ayar: results/ml_model.json'dan okunur.
    1. aşama (pencere, kaynak, hedef): sayımlar, toplamlar, port ve kaynak port HLL taslakları
    2. aşama (pencere, kaynak): taslak birleşimi → farklı port / kaynak port (yaklaşık, Flink'te tam),
       satır sayısı → farklı hedef (tam), en büyük cnt → tek hedefe en çok bağlantı, toplam/sayı → ortalamalar
    İki aşama tek zincir: ayrı iki groupBy'ı union ile birleştirmek Kafka kaynağını İKİ KEZ okuturdu
    (her dal kendi taramasını yapar, numInputRows iki katı çıkar)."""
    from pyspark.ml import PipelineModel
    from pyspark.ml.functions import vector_to_array
    kart = json.load(open(os.path.join(PROJE, "results", "ml_model.json")))
    modeller = {ad: PipelineModel.load(os.path.join(PROJE, kart[ad]["model_dosyasi"]["mllib"]))
                for ad in ["DOS", "PORT_SCAN"]}
    print(f"[spark] model yüklendi: {[kart[a]['model_dosyasi']['mllib'] for a in modeller]}", file=sys.stderr, flush=True)
    c = F.col
    oran = lambda kosul: F.sum(F.when(kosul, 1).otherwise(0))
    ort_alanlar = ["sure_sn", "iat_sn", "fwd_paket", "bwd_paket", "fwd_bayt", "bwd_bayt", "paket_boyu"]
    s1 = (akis.groupBy(F.window("ts", "1 minute").alias("w"), "src_ip", "dst_ip")
          .agg(F.count("*").alias("cnt"),
               F.hll_sketch_agg(F.when(c("dst_port") < 32768, c("dst_port")), 12).alias("sk_port"),
               F.hll_sketch_agg("src_port", 12).alias("sk_kport"),
               oran(c("syn") > 0).alias("n_syn"), oran(c("rst") > 0).alias("n_rst"), oran(c("fin") > 0).alias("n_fin"),
               oran(c("bwd_paket") == 0).alias("n_cevapsiz"),
               oran(c("fwd_paket") + c("bwd_paket") <= 3).alias("n_kucuk"),
               F.max("sure_sn").alias("maks_sure"),
               *[F.sum(x).alias(f"t_{x}") for x in ort_alanlar],
               *[F.count(x).alias(f"n_{x}") for x in ort_alanlar],
               F.sum("is_portscan").alias("ps_n"), F.sum("is_dos").alias("dos_n"),
               F.max("ingest_ms").alias("max_ingest_ms"), F.max("seq").alias("max_seq")))
    s2 = (s1.groupBy(F.window(F.window_time("w"), "1 minute").alias("w"), "src_ip")
          .agg(F.sum("cnt").alias("n_akis"),
               F.hll_sketch_estimate(F.hll_union_agg("sk_port")).alias("farkli_port"),
               F.count("*").alias("farkli_hedef"),
               F.max("cnt").alias("hedef_baglanti"),
               F.hll_sketch_estimate(F.hll_union_agg("sk_kport")).alias("farkli_kaynak_port"),
               *[F.sum(x).alias(x) for x in ["n_syn", "n_rst", "n_fin", "n_cevapsiz", "n_kucuk"]],
               F.max("maks_sure").alias("maks_sure_sn"),
               *[F.sum(f"t_{x}").alias(f"t_{x}") for x in ort_alanlar],
               *[F.sum(f"n_{x}").alias(f"n_{x}") for x in ort_alanlar],
               F.sum("ps_n").alias("ps_n"), F.sum("dos_n").alias("dos_n"),
               F.max("max_ingest_ms").alias("max_ingest_ms"), F.max("max_seq").alias("max_seq")))
    oz = s2.where(c("n_akis") >= kart["DOS"]["on_filtre_n_akis"])
    for x, ad in [("n_syn", "syn_orani"), ("n_rst", "rst_orani"), ("n_fin", "fin_orani"),
                  ("n_cevapsiz", "cevapsiz_orani"), ("n_kucuk", "kucuk_akis_orani")]:
        oz = oz.withColumn(ad, c(x) / c("n_akis"))
    for x, ad in [("sure_sn", "ort_sure_sn"), ("iat_sn", "ort_iat_sn"), ("fwd_paket", "ort_fwd_paket"),
                  ("bwd_paket", "ort_bwd_paket"), ("fwd_bayt", "ort_fwd_bayt"), ("bwd_bayt", "ort_bwd_bayt"),
                  ("paket_boyu", "ort_paket_boyu")]:
        oz = oz.withColumn(ad, c(f"t_{x}") / c(f"n_{x}"))
    # Model: diskteki MLlib PipelineModel'i her pencere satırına uygula (log1p → vektör → ölçekleme → LR).
    # transform her adımı ayrı kolon olarak ekler; iki model aynı kolon adlarını kullandığı için her modelden
    # sonra yalnızca olasılık tutulur.
    for ad, kolon in [("DOS", "p_dos"), ("PORT_SCAN", "p_ps")]:
        onceki = oz.columns
        oz = (modeller[ad].transform(oz)
                .withColumn(kolon, vector_to_array("probability")[1])
                .select(*onceki, kolon))

    def alarm(tur, p, pay):
        return F.struct(F.lit(tur).alias("alert_type"), p.alias("p"),
                        F.round(1000 * p).cast("long").alias("value"),
                        (pay / c("n_akis")).cast("double").alias("attack_share"))

    adaylar = F.array(alarm("DOS", c("p_dos"), c("dos_n")), alarm("PORT_SCAN", c("p_ps"), c("ps_n")))
    esik = {"DOS": kart["DOS"]["esik_olasilik"], "PORT_SCAN": kart["PORT_SCAN"]["esik_olasilik"]}
    secilen = F.filter(adaylar, lambda x: ((x["alert_type"] == "DOS") & (x["p"] >= esik["DOS"]))
                       | ((x["alert_type"] == "PORT_SCAN") & (x["p"] >= esik["PORT_SCAN"])))
    return (oz.select("w", "src_ip", "n_akis", "ps_n", "dos_n", "max_ingest_ms", "max_seq",
                      F.explode(secilen).alias("a"))
              .select("a.alert_type", "src_ip", F.lit(None).cast("string").alias("dst_ip"),
                      F.date_format("w.start", "yyyy-MM-dd HH:mm:ss").alias("window_start"),
                      (F.unix_timestamp("w.start") * 1000).alias("window_start_ms"),
                      "a.value", c("n_akis").cast("long").alias("n_flows"), "a.attack_share",
                      (c("ps_n") / c("n_akis")).cast("double").alias("portscan_share"),
                      (c("dos_n") / c("n_akis")).cast("double").alias("dos_share"),
                      c("max_ingest_ms").cast("long").alias("max_ingest_ms"), c("max_seq").cast("long").alias("max_seq"),
                      F.lit("spark-ml").alias("engine")))


if __name__ == "__main__":
    main()
