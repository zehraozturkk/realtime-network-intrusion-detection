"""
results/ml_model.json → flink_jobs/detect_ml.sql
SQL modeli İÇERMEZ: model models/*.onnx dosyasındadır, UDF onu yükler. İki sürüm üretilir:
  detect_ml.sql       → Java UDF (flink_udf/, ONNX Runtime Java; ana hat)
  detect_ml_pyudf.sql → Python UDF (flink_jobs/ml_udf.py, onnxruntime; Python çıkarımının maliyetini ölçmek için)
Bu betik yalnızca özellik sırasını, ön filtreyi ve karar eşiğini (ayar) SQL'e yazar.
Model yeniden eğitilirse (aynı özelliklerle) SQL'i yeniden üretmek gerekmez; eşik değişirse gerekir.
  python experiments/ml_sql_uret.py
"""
import json
import os
import sys

PROJE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJE, "notebooks"))
from ml_hat import OZELLIKLER  # noqa: E402

SABLON = r"""-- 03 – Flink SQL ile canlı DoS ve port tarama tespiti: LOJİSTİK REGRESYON (ana tespit hattı)
--
-- BU DOSYA ÜRETİLİR: python experiments/ml_sql_uret.py  (kaynak: results/ml_model.json)
-- Çalıştırma: docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/flink/jobs/detect_ml.sql
--
-- Model notebooks/03_ml.ipynb'de Spark MLlib ile eğitildi (offline). Burada yalnızca uygulanıyor (online):
--   1) Her (kaynak IP, 1 dk) penceresi için 18 davranış özelliği          → kaynak_ozet + hedef_maks
--   2) {UDF_ACIKLAMA} ONNX model dosyasını yükler ve olasılığı hesaplar → ozellik
--        models/dos_lr.onnx, models/portscan_lr.onnx (Spark MLlib PipelineModel'inden dışa aktarıldı)
--   3) olasılık ≥ eşik → alarm                                              → INSERT INTO alerts
-- Eşikler 5 katlı zaman bloklu CV'nin katlar dışı tahminlerinden seçildi (precision ≥ %90 içinde en yüksek recall).
-- Etiket alanları (label, is_portscan, is_dos) modele GİRMEZ; yalnızca alarma "saldırı payı" olarak yazılır.

-- ---------- Çalışma ayarları (koşucu bu satırları değiştirir) ----------
SET 'pipeline.name' = 'detect';
SET 'parallelism.default' = '2';
SET 'execution.checkpointing.interval' = '5 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.dir' = 'file:///opt/flink/checkpoints/detect';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
SET 'table.local-time-zone' = 'UTC';
SET 'table.exec.source.idle-timeout' = '5 s';
-- Özellik tablosunun iki yarısı (kaynak_ozet, hedef_maks) düz join ile birleşiyor: Flink 2.2 pencere toplamasının ardından
-- gelen join'i WindowJoin'e çevirmiyor. İki taraf aynı watermark'la aynı anda geldiği için eşleşme hemen olur;
-- TTL eski pencereleri join state'inden siler (yoksa state sonsuza kadar büyür). Pencere toplamaları TTL'den etkilenmez.
SET 'table.exec.state.ttl' = '10 min';
{UDF_KAYIT}
-- ---------- Kaynak: Kafka "flows" ----------
CREATE TABLE flows (
  seq          BIGINT,
  event_ms     BIGINT,
  src_ip       STRING,
  dst_ip       STRING,
  dst_port     INT,
  protocol     INT,
  syn          INT,
  label        STRING,
  is_portscan  INT,
  is_dos       INT,
  src_port     INT,
  sure_sn      DOUBLE,      -- akış süresi (sn)
  iat_sn       DOUBLE,      -- paketler arası ortalama süre (sn)
  fwd_paket    DOUBLE,
  bwd_paket    DOUBLE,
  fwd_bayt     DOUBLE,
  bwd_bayt     DOUBLE,
  paket_boyu   DOUBLE,
  rst          INT,
  fin          INT,
  ingest_ms    BIGINT,
  ts AS TO_TIMESTAMP_LTZ(event_ms, 3),
  WATERMARK FOR ts AS ts - INTERVAL '2' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'flows',
  'properties.bootstrap.servers' = 'kafka:29092',
  'properties.group.id' = 'flink-detect',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

-- ---------- Çıktı: Kafka "alerts" (exactly-once) — eşik hattıyla aynı şema ----------
--   value = modelin olasılığı × 1000 (binde),  dst_ip = NULL (model kaynak IP penceresine karar verir)
CREATE TABLE alerts (
  alert_type       STRING,
  src_ip           STRING,
  dst_ip           STRING,
  window_start     STRING,
  window_start_ms  BIGINT,
  `value`          BIGINT,
  n_flows          BIGINT,
  attack_share     DOUBLE,
  portscan_share   DOUBLE,
  dos_share        DOUBLE,
  max_ingest_ms    BIGINT,
  max_seq          BIGINT,
  engine           STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'alerts',
  'properties.bootstrap.servers' = 'kafka:29092',
  'format' = 'json',
  'sink.delivery-guarantee' = 'exactly-once',
  'sink.transactional-id-prefix' = 'detect-alerts',
  'properties.transaction.timeout.ms' = '600000'
);

-- ---------- 1a) Kaynak IP başına pencere özellikleri ----------
CREATE TEMPORARY VIEW kaynak_ozet AS
SELECT window_start, window_end, src_ip,
       COUNT(*)                                                       AS n_akis,
       COUNT(DISTINCT CASE WHEN dst_port < 32768 THEN dst_port END)   AS farkli_port,
       COUNT(DISTINCT dst_ip)                                         AS farkli_hedef,
       COUNT(DISTINCT src_port)                                       AS farkli_kaynak_port,
       AVG(CAST(CASE WHEN syn > 0 THEN 1 ELSE 0 END AS DOUBLE))       AS syn_orani,
       AVG(CAST(CASE WHEN rst > 0 THEN 1 ELSE 0 END AS DOUBLE))       AS rst_orani,
       AVG(CAST(CASE WHEN fin > 0 THEN 1 ELSE 0 END AS DOUBLE))       AS fin_orani,
       AVG(CAST(CASE WHEN bwd_paket = 0 THEN 1 ELSE 0 END AS DOUBLE)) AS cevapsiz_orani,
       AVG(CAST(CASE WHEN fwd_paket + bwd_paket <= 3 THEN 1 ELSE 0 END AS DOUBLE)) AS kucuk_akis_orani,
       AVG(sure_sn)     AS ort_sure_sn,
       MAX(sure_sn)     AS maks_sure_sn,
       AVG(iat_sn)      AS ort_iat_sn,
       AVG(fwd_paket)   AS ort_fwd_paket,
       AVG(bwd_paket)   AS ort_bwd_paket,
       AVG(fwd_bayt)    AS ort_fwd_bayt,
       AVG(bwd_bayt)    AS ort_bwd_bayt,
       AVG(paket_boyu)  AS ort_paket_boyu,
       AVG(CAST(is_portscan AS DOUBLE)) AS portscan_share,
       AVG(CAST(is_dos AS DOUBLE))      AS dos_share,
       MAX(ingest_ms)   AS max_ingest_ms,
       MAX(seq)         AS max_seq
FROM TABLE(TUMBLE(TABLE flows, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, src_ip;

-- ---------- 1b) Tek hedefe en çok bağlantı: (kaynak, hedef) say → kaynak başına en büyüğü ----------
-- İki pencere toplaması zincirlenir (cascading window aggregation): ilkinin window_time'ı ikincinin zamanı olur.
CREATE TEMPORARY VIEW hedef_sayim AS
SELECT window_time AS rowtime, src_ip, dst_ip, COUNT(*) AS cnt
FROM TABLE(TUMBLE(TABLE flows, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, window_time, src_ip, dst_ip;

CREATE TEMPORARY VIEW hedef_maks AS
SELECT window_start, window_end, src_ip, MAX(cnt) AS hedef_baglanti
FROM TABLE(TUMBLE(TABLE hedef_sayim, DESCRIPTOR(rowtime), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, src_ip;

-- ---------- 2) Özellik birleştirme (aynı pencere anahtarıyla düz join, TTL'li) + model ----------
-- Ön filtre: < {ON_FILTRE} akışlı pencere etiket tanımı gereği saldırı olamaz, modele gitmez.
CREATE TEMPORARY VIEW ozellik AS
SELECT a.*, b.hedef_baglanti,
       dos_olasilik({OZELLIKLER})      AS p_dos,
       portscan_olasilik({OZELLIKLER}) AS p_ps
FROM kaynak_ozet a
JOIN hedef_maks b
  ON a.src_ip = b.src_ip AND a.window_start = b.window_start AND a.window_end = b.window_end
WHERE a.n_akis >= {ON_FILTRE};

-- ---------- 3) Alarm: iki model tek INSERT'te (tek Kafka sink → tek transactional-id) ----------
INSERT INTO alerts
SELECT 'DOS', src_ip, CAST(NULL AS STRING),
       DATE_FORMAT(window_start, 'yyyy-MM-dd HH:mm:ss'),
       UNIX_TIMESTAMP(DATE_FORMAT(window_start, 'yyyy-MM-dd HH:mm:ss')) * 1000,
       CAST(ROUND(1000 * p_dos) AS BIGINT), n_akis,
       dos_share, portscan_share, dos_share, max_ingest_ms, max_seq, 'flink-ml'
FROM ozellik
WHERE p_dos >= {DOS_ESIK}

UNION ALL

SELECT 'PORT_SCAN', src_ip, CAST(NULL AS STRING),
       DATE_FORMAT(window_start, 'yyyy-MM-dd HH:mm:ss'),
       UNIX_TIMESTAMP(DATE_FORMAT(window_start, 'yyyy-MM-dd HH:mm:ss')) * 1000,
       CAST(ROUND(1000 * p_ps) AS BIGINT), n_akis,
       portscan_share, portscan_share, dos_share, max_ingest_ms, max_seq, 'flink-ml'
FROM ozellik
WHERE p_ps >= {PS_ESIK};
"""


UDF = {
    "java": {
        "dosya": "detect_ml.sql",
        "aciklama": "Java UDF (flink_udf/, jars/ml-udf.jar)",
        "kayit": """-- ---------- ML çıkarımı: Java UDF (ONNX Runtime, Flink görevinin kendi JVM'inde) ----------
-- jars/ml-udf.jar ve jars/onnxruntime-*.jar Flink'in classpath'inde (lib/ek); derleme: flink_udf/derle.sh
CREATE TEMPORARY SYSTEM FUNCTION dos_olasilik AS 'ml.DosOlasilik' LANGUAGE JAVA;
CREATE TEMPORARY SYSTEM FUNCTION portscan_olasilik AS 'ml.PortscanOlasilik' LANGUAGE JAVA;
"""},
    "python": {
        "dosya": "detect_ml_pyudf.sql",
        "aciklama": "Python UDF (flink_jobs/ml_udf.py)",
        "kayit": """-- ---------- ML çıkarımı: Python UDF (karşılaştırma: Python çıkarımının maliyeti) ----------
-- Python işçisi her TaskManager slotunda ayrı süreç olarak açılır; satırlar Arrow ile toplu gider.
-- Bir paket (bundle) en geç 'bundle.time' ms'de ya da watermark gelince Python'a gönderilir.
SET 'python.executable' = 'python3';
SET 'python.client.executable' = 'python3';
SET 'python.files' = '/opt/flink/jobs/ml_udf.py';
SET 'python.fn-execution.bundle.time' = '100';
CREATE TEMPORARY SYSTEM FUNCTION dos_olasilik AS 'ml_udf.dos_olasilik' LANGUAGE PYTHON;
CREATE TEMPORARY SYSTEM FUNCTION portscan_olasilik AS 'ml_udf.portscan_olasilik' LANGUAGE PYTHON;
"""},
}


def main():
    m = json.load(open(os.path.join(PROJE, "results", "ml_model.json")))
    dos, ps = m["DOS"], m["PORT_SCAN"]
    a = lambda c: f"a.{c}" if c != "hedef_baglanti" else "b.hedef_baglanti"
    assert dos["ozellikler"] == ps["ozellikler"] == OZELLIKLER, "model özellikleri ml_hat.OZELLIKLER ile aynı değil"
    ozellikler = ", ".join(a(c) for c in OZELLIKLER)
    sql = (SABLON.replace("{OZELLIKLER}", ozellikler)
                 .replace("{DOS_ESIK}", f"{dos['esik_olasilik']:.10g}").replace("{PS_ESIK}", f"{ps['esik_olasilik']:.10g}")
                 .replace("{ON_FILTRE}", str(dos["on_filtre_n_akis"])))
    for u in UDF.values():
        yol = os.path.join(PROJE, "flink_jobs", u["dosya"])
        metin = sql.replace("{UDF_KAYIT}", u["kayit"]).replace("{UDF_ACIKLAMA}", u["aciklama"])
        open(yol, "w", encoding="utf-8").write(metin)
        print("yazıldı:", os.path.relpath(yol, PROJE))


if __name__ == "__main__":
    main()
