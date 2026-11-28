-- 03 – Flink SQL ile canlı port tarama ve DoS tespiti (ana motor)
--
-- Çalıştırma (proje klasöründe):
--   docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/flink/jobs/detect.sql
-- Deney koşucusu (experiments/kosucu.py) aşağıdaki SET satırlarını değiştirip bir kopyasını çalıştırır.
--
-- Kurallar (eşikler results/esikler.json, 01_spark_eda'da veriden seçildi):
--   PORT_SCAN : bir kaynak IP 1 dk içinde 32768 altındaki > 500 farklı hedef porta gidiyorsa
--   DOS       : bir kaynak IP 1 dk içinde tek bir hedef IP'ye > 2000 bağlantı açıyorsa
-- Etiket alanları (label, is_portscan, is_dos) kurala GİRMEZ; sadece alarma "saldırı payı" olarak yazılır.

-- ---------- Çalışma ayarları (koşucu bu satırları değiştirir) ----------
SET 'pipeline.name' = 'detect-flink-d3-rampa-p2-zincirsiz';
SET 'parallelism.default' = '2';
SET 'execution.checkpointing.interval' = '5 s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
SET 'execution.checkpointing.dir' = 'file:///opt/flink/checkpoints/flink-d3-rampa-p2-zincirsiz';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
SET 'pipeline.operator-chaining.enabled' = 'false';
SET 'table.local-time-zone' = 'UTC';
SET 'table.exec.source.idle-timeout' = '5 s';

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
  ingest_ms    BIGINT,
  ts AS TO_TIMESTAMP_LTZ(event_ms, 3),
  -- Producer kayıtları zamana göre sıralı basıyor; 8 partition arasındaki küçük kaymalar için 2 sn pay
  WATERMARK FOR ts AS ts - INTERVAL '2' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'flows',
  'properties.bootstrap.servers' = 'kafka:29092',
  'properties.group.id' = 'flink-flink-d3-rampa-p2-zincirsiz',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

-- ---------- Çıktı: Kafka "alerts" (exactly-once) ----------
-- Kafka işlemleri (transaction) checkpoint ile birlikte commit edilir: işçi çökse bile
-- read_committed okuyan tüketici her alarmı tam bir kez görür. Bedeli: alarm ancak bir sonraki
-- checkpoint tamamlanınca görünür → gecikmeye en fazla bir checkpoint aralığı eklenir.
CREATE TABLE alerts (
  alert_type       STRING,
  src_ip           STRING,
  dst_ip           STRING,     -- PORT_SCAN için NULL
  window_start     STRING,     -- 'yyyy-MM-dd HH:mm:ss' UTC
  window_start_ms  BIGINT,
  `value`          BIGINT,     -- farklı port sayısı ya da hedefe bağlantı sayısı
  n_flows          BIGINT,     -- penceredeki toplam akış (kaynak, PORT_SCAN) / (kaynak, hedef, DOS)
  attack_share     DOUBLE,     -- penceredeki akışların ilgili saldırı etiketli payı (PortScan / DoS)
  portscan_share   DOUBLE,
  dos_share        DOUBLE,
  max_ingest_ms    BIGINT,     -- penceredeki son kaydın Kafka'ya giriş anı → gecikme referansı
  max_seq          BIGINT,
  engine           STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'alerts',
  'properties.bootstrap.servers' = 'kafka:29092',
  'format' = 'json',
  'sink.delivery-guarantee' = 'exactly-once',
  'sink.transactional-id-prefix' = 'detect-flink-d3-rampa-p2-zincirsiz-1795788293',
  'properties.transaction.timeout.ms' = '600000'
);

-- İki kural UNION ALL ile TEK bir INSERT'te birleşir. İki ayrı INSERT iki ayrı Kafka sink'i açar;
-- ikisi aynı transactional-id önekini kullanınca birbirinin işlemini düşürür (fencing).
INSERT INTO alerts

-- Kural 1: PORT_SCAN
SELECT 'PORT_SCAN', src_ip, CAST(NULL AS STRING),
       DATE_FORMAT(window_start, 'yyyy-MM-dd HH:mm:ss'),
       UNIX_TIMESTAMP(DATE_FORMAT(window_start, 'yyyy-MM-dd HH:mm:ss')) * 1000,
       farkli_port, n_flows, portscan_share, portscan_share, dos_share, max_ingest_ms, max_seq, 'flink'
FROM (
  SELECT window_start, src_ip,
         COUNT(DISTINCT CASE WHEN dst_port < 32768 THEN dst_port END) AS farkli_port,
         COUNT(*)                          AS n_flows,
         AVG(CAST(is_portscan AS DOUBLE))  AS portscan_share,
         AVG(CAST(is_dos AS DOUBLE))       AS dos_share,
         MAX(ingest_ms)                    AS max_ingest_ms,
         MAX(seq)                          AS max_seq
  FROM TABLE(TUMBLE(TABLE flows, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
  GROUP BY window_start, window_end, src_ip
)
WHERE farkli_port > 500

UNION ALL

-- Kural 2: DOS (tek hedefe aşırı bağlantı)
SELECT 'DOS', src_ip, dst_ip,
       DATE_FORMAT(window_start, 'yyyy-MM-dd HH:mm:ss'),
       UNIX_TIMESTAMP(DATE_FORMAT(window_start, 'yyyy-MM-dd HH:mm:ss')) * 1000,
       baglanti, baglanti, dos_share, portscan_share, dos_share, max_ingest_ms, max_seq, 'flink'
FROM (
  SELECT window_start, src_ip, dst_ip,
         COUNT(*)                          AS baglanti,
         AVG(CAST(is_portscan AS DOUBLE))  AS portscan_share,
         AVG(CAST(is_dos AS DOUBLE))       AS dos_share,
         MAX(ingest_ms)                    AS max_ingest_ms,
         MAX(seq)                          AS max_seq
  FROM TABLE(TUMBLE(TABLE flows, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
  GROUP BY window_start, window_end, src_ip, dst_ip
)
WHERE baglanti > 2000;
