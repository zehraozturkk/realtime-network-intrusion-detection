# Flink Canlı Ağ Saldırısı İzleme – 6 Günlük Plan

Nov 23, 2026 · @Yusuf

## Genel bakış

Hedef: 30 Kasım teslimine kadar Flink ile canlı port tarama ve anormal bağlantı tespiti yapan bir hat kurmak, aynı mantığı Spark Structured Streaming ile de çalıştırmak ve iki motoru gecikme, backpressure, checkpoint ve toparlanma açısından ölçmek.

**Rol dağılımı:** Flink **ana motor**, Spark Structured Streaming aynı hattın **karşılaştırma motoru**, Spark batch ise **veri hazırlama ve EDA**. Hocaya teyit için tek cümle: "Flink ana motor, Spark Structured Streaming aynı boru hattının karşılaştırma motoru olacak, uygun mu?"

**Mimari:**

```
CIC-IDS2017 CSV → 01 Spark batch (EDA + temizlik) → flows_100.parquet + esikler.json
                                                        │
                          producer.py (1K–50K kayıt/sn, her kayda ingest_ms)
                                                        ▼
                                    Kafka topic "flows" (8 partition)
                         ┌──────────────────────────┴───────────────────────────┐
          03 Flink SQL job (ana motor)              04 Spark Structured Streaming (karşılaştırma)
                         ▼                                             ▼
          Kafka "alerts" (exactly-once)              Kafka "alerts_spark"
                         └──────────────────────────┬───────────────────────────┘
                  alert_monitor.py + 05 metrik toplayıcı → results/*.csv → 06 Sonuçlar
```

Kafka ortada olduğu için iki motor aynı girdiyi aynı hızda alır, kıyas adil olur. Producer hızı artırılarak backpressure bilerek oluşturulabilir.

**Hazır olanlar:** Docker'da Flink 2.2 ve Kafka 3.9 çalışıyor, conda `bigdata` ortamı kurulu. `01_spark_eda.ipynb`, `detect.sql`, `producer.py` ve `alert_monitor.py` yazıldı, çalıştırılmayı bekliyor.

**Çalışma ortamı: yerel Jupyter, Colab değil.** Kafka ve Flink senin Mac'inde çalışıyor ve Colab bunlara erişemez. Veriyi her seferinde Colab'a yüklemek de zaman kaybı olur. EDA dahil her şeyi VS Code içindeki Jupyter notebook'larında, `bigdata` kernel'i ile yap. Kod dosyaları (producer, Flink job'ı) `.py`, analiz ve grafikler `.ipynb` olacak.

**Klasör yapısı:**

```
proje/
  docker-compose.yml   reset_topics.sh
  producer.py          alert_monitor.py
  data/          # TrafficLabelling CSV'leri + flows_100/25.parquet
  jars/          # Flink Kafka bağlayıcısı
  checkpoints/   # Flink checkpoint'leri
  notebooks/     # 01_spark_eda.ipynb, eda_hat.py, 06_sonuclar.ipynb
  flink_jobs/    # detect.sql
  spark_jobs/    # detect_spark.py
  experiments/   # deney koşturucu + metrik toplayıcı
  results/       # esikler.json, deney CSV'leri, grafikler
```

## Kurulacaklar

Altyapının çoğu hazır. Kalan üç kurulum Flink ve Spark job'larının çalışması için gerekli.

- [x] Docker Desktop (8 CPU, 12 GB) + Flink 2.2 + Kafka 3.9
- [x] conda `bigdata` ortamı: PySpark, Java 17, pandas, Jupyter, matplotlib
- [x] VS Code + Jupyter, kernel olarak `bigdata`
- [ ] Ek paketler: `conda install -c conda-forge python-confluent-kafka pyarrow psutil -y`
- [ ] Flink'in Kafka bağlayıcısı (`flink-sql-connector-kafka-5.0.0-2.2.jar`) → `jars/` (gun2\_flink.zip adımları)
- [ ] Spark'ın Kafka paketi (`spark-sql-kafka-0-10`): `detect_spark.py` ilk çalıştığında otomatik iner

## Notebook ve dosyalar

Projede altı aşama var. Uzun süre çalışan süreçler (producer, job'lar, deneyler) script, analiz ve grafikler notebook olarak hazırlanıyor.

| # | Dosya | Teknoloji | Ne yapar | Durum |
| --- | --- | --- | --- | --- |
| 01 | `notebooks/01_spark_eda.ipynb` + `eda_hat.py` | Spark batch | CSV okuma ve temizlik (boşluklu kolon adları, Infinity/NaN, latin-1 karakterler, 12 saat formatı), pencere tablosu, eşik seçimi, sıralı parquet yazımı, pandas ile Spark local\[1/2/4/8\] benchmark'ı | Hazır, çalıştırılacak |
| 02 | `producer.py` | Python + Kafka | Parquet'i Kafka'ya 1K/5K/20K/50K kayıt/sn hızda basar, her kayda `ingest_ms` ekler | Hazır; etiket alanı eklenecek |
| 03 | `flink_jobs/detect.sql` | Flink SQL | Event-time, watermark, 1 dk pencere. PORT\_SCAN: >500 farklı port. DOS: tek hedefe >2000 bağlantı. Checkpoint açık | Hazır; exactly-once ve saldırı payı eklenecek |
| — | `alert_monitor.py` | Python | Alarmları dinler, gecikmeyi (alarm anı − `ingest_ms`) CSV'ye yazar | Hazır |
| 04 | `spark_jobs/detect_spark.py` | Spark Structured Streaming | Aynı kurallar. Farklı port için `approx_count_distinct` (streaming'de `countDistinct` desteklenmiyor), `checkpointLocation` | Yazılacak (Cuma) |
| 05 | `experiments/` | Python | Deneyleri otomatik koşturur. Flink REST API'den backpressure ve checkpoint, Spark'tan `lastProgress` metriklerini toplar | Yazılacak (Cuma) |
| 06 | `notebooks/06_sonuclar.ipynb` | Spark + matplotlib | Deney CSV'lerinden p50/p95/p99 gecikme, throughput, precision/recall tabloları ve grafikleri | Yazılacak (Cumartesi) |

**Kaçınılanlar:** Tespiti sürücüde Python döngüsüyle yapmak ve veri hazırlığını pandas ile yapmak. Producer'ın parquet'i okuması veri hazırlığı değil, trafik simülasyonudur.

## Kalan günler (26–30 Kasım)

Teslim 30 Kasım Pazartesi. Kodları Claude hazırlıyor; senin işin çalıştırmak, sonuçları kontrol etmek ve raporu yazmak.

| Gün | Senin işin | Claude'un hazırlayacağı | Gün sonu çıktısı |
| --- | --- | --- | --- |
| Per 26 Kas (bugün) | `01_spark_eda` notebook'unu çalıştır, ÖZET'i gönder. Sonra gun2\_flink adımlarıyla Flink'te ilk alarmları gör | Producer'a etiket alanı; `detect.sql`'e exactly-once ve saldırı payı | Eşikler + benchmark, Flink ilk alarmlar |
| Cum 27 Kas | Flink alarmlarını etiketlerle kontrol et, gecikme ölçümü çalışsın | `detect_spark.py` (04), deney koşturucu ve metrik toplayıcı (05) | İki motor da alarm üretiyor |
| Cmt 28 Kas | Flink deneyleri 1–5 | `06_sonuclar.ipynb` iskeleti | Flink sonuç CSV'leri |
| Paz 29 Kas | Spark deneyleri, 06 ile tablolar ve grafikler | Rapor iskeleti | Karşılaştırma grafikleri |
| Pzt 30 Kas | Rapor, son kontrol, teslim | Rapor metnine geri bildirim | Teslim |

Kayma olursa şu sırayla kesilir: Spark'ta backpressure ve checkpoint tek koşuya iner, 50K hız seviyesi çıkar, paralellik 8 çıkar. Flink'in dört metriği her durumda kalır.

## Deney matrisi ve teslim edilecekler

Beş deney var ve her biri iki motorda da çalıştırılıyor. Tam matris (hız × paralellik) sadece 1. ve 2. deneyde uygulanıyor. 3–5. deneyler sabit ayarda (paralellik 2, 10K kayıt/sn) koşuluyor, yoksa 4 güne sığmaz. Docker'a 8 CPU ve 12 GB ayrılıyor, Spark da aynı paralellikte `local[n]` ile çalışıyor ki kıyas adil olsun.

| # | Ölçüt | Değişen | Flink'te ölçüm | Spark'ta ölçüm |
| --- | --- | --- | --- | --- |
| 1 | Gecikme | Hız 1K/5K/20K/50K kayıt/sn × paralellik 1/2/4 | Alarm anı − `ingest_ms` → p50/p95/p99 (ms) | Aynı ölçüm + trigger aralığının etkisi |
| 2 | Throughput ve ölçeklenebilirlik | Paralellik 1/2/4/8 × veri %25/%100 | İşlenen kayıt/sn, toplam süre (REST) | `processedRowsPerSecond`, toplam süre |
| 3 | Backpressure | Producer hızı kademeli artırılıyor | REST `/backpressure`, busy ve backpressured ms | `inputRowsPerSecond` ile `processedRowsPerSecond` farkı, Kafka consumer lag |
| 4 | Checkpoint maliyeti | Aralık 1/5/10 sn | Checkpoint süresi ve boyutu (REST), throughput etkisi | Batch süresi, offset ve commit log |
| 5 | Toparlanma | Çalışırken işçi öldürülüyor | TaskManager `docker kill` → yeniden çalışma süresi, kayıp veya çift alarm | Query durdurulup checkpoint'ten başlatılıyor → aynı ölçümler |

**Doğruluk:** Alarmlar penceredeki gerçek etiketle eşleştirilip precision ve recall hesaplanıyor (06'da, Spark ile).

## Gelen öneriden ne aldık, ne almadık

| Öneri | Karar | Neden |
| --- | --- | --- |
| Kayan pencere (10 sn kayma, 1 dk), eşik >50 port | **Almadık.** 1 dk tumbling pencere, eşik 500 | Timestamp'lerin %81'inde saniye yok, 10 sn kayma anlamsız. EDA'da eşik 50'nin precision'ı %36, 500'ün %92 |
| z-skoru ile anormal bağlantı (keyed state) | **İsteğe bağlı**, vakit kalırsa | Pencereli sayımlar zaten keyed state kullanıyor ve checkpoint'leniyor. Gerekirse Flink SQL OVER penceresiyle, PyFlink'e gerek kalmadan eklenebilir |
| Değerlendirme Flink'te | **Kısmen.** Flink alarma penceredeki saldırı payını yazar, precision/recall 06'da Spark ile | Tespit motorda kalıyor, analiz Spark'ta. Sürücüde tespit yapılmıyor |
| Exactly-once çıktı | **Aldık** | Toparlanma deneyinde çift alarm ölçümü için gerekli |
| Spark'ta `approx_count_distinct` | **Aldık** | Streaming'de `countDistinct` desteklenmiyor; raporda fark belirtilecek |
| p99 gecikme, Kafka consumer lag | **Aldık** | Ek maliyeti düşük |
| Spark'ı da Docker'a koymak | **Almadık.** Yerel PySpark `local[n]` | Aynı makine, paralellik eşitleniyor, kurulum yükü yok |
| 02–05 için ayrı notebook'lar | **Script olarak** | Producer, job'lar ve deneyler uzun süre çalışan süreçler; notebook'a uygun değil |

**Teslim edilecekler**

- [ ] Kod: `docker-compose.yml`, `producer.py`, `detect.sql`, `detect_spark.py`, `experiments/`, `alert_monitor.py`
- [ ] Notebook'lar: `01_spark_eda.ipynb`, `06_sonuclar.ipynb`
- [ ] Rapor: mimari diyagramı, EDA bulguları ve eşikler, deney tabloları ve grafikleri, yorumlar
- [ ] Kısıtlar bölümü: tek makine, dakika çözünürlüklü zaman damgası, yeniden oynatılan trafik, yavaş DoS'un kurallarla yakalanamaması, Spark'ta yaklaşık distinct sayım
