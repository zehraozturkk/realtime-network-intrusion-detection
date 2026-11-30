# Flink ile Canlı Ağ Saldırısı İzleme

CIC-IDS2017 ağ akışları üzerinde **port tarama** ve **DoS (anormal bağlantı)** tespiti yapan bir akış işleme hattı. Tespit, Spark MLlib ile geçmiş veride eğitilen bir **lojistik regresyon** modeliyle yapılır (offline eğitim, online çıkarım). Aynı model hem **Apache Flink SQL** (ana motor) hem **Spark Structured Streaming** (karşılaştırma motoru) içinde çalışır. İki motor aynı Kafka girdisi üzerinde dört ölçütte karşılaştırılır:

1. **Gecikme:** alarmın pencerenin son kaydından sonra ne kadar sürede tüketiciye ulaştığı
2. **Throughput ve backpressure:** azami işleme hızı, artan yük altındaki davranış
3. **Checkpoint:** checkpoint aralığının gecikmeye ve exactly-once bedeline etkisi
4. **Toparlanma:** bir işçi öldürüldüğünde fark etme ve toparlanma süresi, kayıp ya da çift alarm

## Mimari

```
CIC-IDS2017 CSV → 01 Spark batch (EDA + temizlik)
                 → 03 Spark MLlib (sızıntısız CV, model seçimi) → ml_model.json (katsayılar + eşik)
                 → ml_model_disa_aktar.py → flows_100.parquet (akış kolonlarıyla)
                                                        │
                          producer.py (1K–200K+ kayıt/sn, her kayda ingest_ms)
                                                        ▼
                                    Kafka topic "flows" (8 partition)
                         ┌──────────────────────────┴───────────────────────────┐
          Flink SQL job (detect_ml.sql)                 Spark Structured Streaming (detect_spark.py)
                         ▼                                             ▼
          Kafka "alerts" (exactly-once)                  Kafka "alerts_spark" (at-least-once)
                         └──────────────────────────┬───────────────────────────┘
                     alert_monitor.py + metrik toplayıcı → results/deneyler/
```

Kafka ortada olduğu için iki motor aynı girdiyi aynı hızda alır.

**İki motor da Docker'da, eşit kaynaklı bir kümede çalışır** (ve sırayla koşulur, aynı anda değil):

| | Flink | Spark |
| --- | --- | --- |
| Yönetici | JobManager | Master + driver (spark-submit) |
| İşçi | 2 TaskManager × 4 slot × 2,5 GB | 2 worker × 4 çekirdek × 2,5 GB |
| Paralellik p | p slot (p ≤ 4 tek TaskManager'da) | `spark.cores.max = p`, executor başına min(p, 4) çekirdek (p ≤ 4 tek worker'da) |
| Toparlanma deneyinde öldürülen | işi çalıştıran TaskManager container'ı | executor'ı çalıştıran worker container'ı |

**Tespit modeli** (1 dk tumbling pencere, event-time, 2 sn watermark):
- Her (kaynak IP, dakika) penceresi için 18 davranış özelliği: akış sayısı, farklı port / hedef / kaynak port sayısı, tek hedefe en çok bağlantı, SYN / RST / FIN / cevapsız / küçük akış oranları, akış süresi, paketler arası süre, paket ve bayt ortalamaları. IP, port numarası ve saat **özellik değil** (saldırganı değil saldırıyı tanısın diye).
- `DOS` ve `PORT_SCAN` için ayrı lojistik regresyon: `logit = b + Σ w · (ln(1+x) − μ) / σ`, olasılık eşiği aşılırsa alarm. Formül Flink SQL'e ve Spark'a [results/ml_model.json](results/ml_model.json) dosyasından üretilir.
- Model seçimi ve değerlendirmesi [notebooks/03_ml.ipynb](notebooks/03_ml.ipynb)'de: zaman blokları + embargo ile sızıntısız bölme, iç içe 5 katlı CV, aşırı öğrenme ölçümü, hiç görülmemiş saldırı türü testi. DoS'ta (katlar dışı) precision %92, recall %91; yavaş DoS'u (slowloris, Slowhttptest) eşik kuralı hiç yakalayamazken model %90'ın üzerinde yakalıyor.
- Önceki eşik kuralı (`detect.sql`, `--tespit kural`) karşılaştırma için duruyor; onunla koşulan deneyler `results/deneyler/` altında.

## Klasör yapısı

| Yol | İçerik |
| --- | --- |
| [docker-compose.yml](docker-compose.yml) | Flink 2.2 (1 JobManager + 2 TaskManager × 4 slot) ve Kafka 3.9 (KRaft, tek broker) |
| [reset_topics.sh](reset_topics.sh) | `flows`, `alerts` ve `alerts_spark` topic'lerini silip yeniden oluşturur |
| [docker-compose.spark.yml](docker-compose.spark.yml) | Spark standalone kümesi (1 master + N worker). Streaming deneylerinde 2 worker × 4 çekirdek (koşucu kurar), batch ölçeklemede worker başına 2 çekirdek. Kafka'nın ağına (`proje_default`) bağlanır |
| [notebooks/01_spark_eda.ipynb](notebooks/01_spark_eda.ipynb) | Spark batch ile EDA, temizlik, eşik seçimi, parquet üretimi, pandas ile Spark kıyası |
| [notebooks/02_spark_kume_adim_adim.ipynb](notebooks/02_spark_kume_adim_adim.ipynb) | Spark kümesinde (Spark Connect) hattı adım adım çalıştırıp partition, task ve shuffle'ı arayüzde gösterir |
| [notebooks/03_ml.ipynb](notebooks/03_ml.ipynb) + [ml_hat.py](notebooks/ml_hat.py) | MLlib ile model seçimi: sızıntısız bölme, iç içe CV, aşırı öğrenme, görülmemiş saldırı türü |
| [notebooks/eda_hat.py](notebooks/eda_hat.py) | EDA benchmark'ı için ayrı süreçte çalışan hat |
| [notebooks/06_sonuclar.ipynb](notebooks/06_sonuclar.ipynb) | Deney çıktılarını Spark ile okuyup özetler, grafikleri `results/grafikler/` altına çizer |
| [producer.py](producer.py) | Parquet'teki akışları belirli bir hızda Kafka'ya basar (trafik simülasyonu) |
| [flink_jobs/detect_ml.sql](flink_jobs/detect_ml.sql) | Flink SQL ML tespit job'ı (üretilir: `experiments/ml_sql_uret.py`) |
| [flink_jobs/detect.sql](flink_jobs/detect.sql) | Önceki eşik kuralı job'ı (karşılaştırma için) |
| [spark_jobs/detect_spark.py](spark_jobs/detect_spark.py) | Aynı tespitin Spark Structured Streaming sürümü (`--tespit ml` / `kural`) |
| [alert_monitor.py](alert_monitor.py) | Alarm topic'ini dinler, her alarm için gecikmeyi CSV'ye yazar |
| [experiments/](experiments/) | Deney koşucusu (`kosucu.py`), metrik toplayıcı, ortak yardımcılar, hızlı özet, küme ölçekleme benchmark'ı, ML modelini dışa aktarma (`ml_model_disa_aktar.py`, `ml_sql_uret.py`) |
| [results/](results/) | `ml_model.json` canlı model, `ml_sizintisiz.json` / `ml_gorulmemis_tur.json` ML değerlendirmesi, `deneyler_ml/` ML hattıyla deneyler, `deneyler/` eşik kuralıyla deneyler, `grafikler/`, `kume_*.json` ölçekleme |
| [jars/indir.sh](jars/indir.sh) | Flink Kafka SQL bağlayıcısını indirir |

## Kurulum

Gerekenler: Docker (en az 12 GB bellek ayrılmış), Python 3.11, Java 17+ (PySpark için).

```bash
# 1) Python ortamı
conda create -n bigdata python=3.11 -y && conda activate bigdata
pip install -r requirements.txt

# 2) Flink ve Spark Kafka bağlayıcıları (repoda yok)
./jars/indir.sh

# 3) Flink + Kafka
docker compose up -d
```

Flink arayüzü: http://localhost:8081, Kafka: `localhost:9092`.

### Veri

`data/flows_100.parquet` ve `data/flows_25.parquet` repoda bulunur (zamana göre sıralı, temizlenmiş akışlar, ML için akış süresi / bayt / paket kolonlarıyla). Producer ve deneyler için bunlar yeterli. Model ya da parquet yeniden üretilecekse (ham veri gerekir):

```bash
python experiments/ml_model_disa_aktar.py     # results/ml_model.json + data/flows_*.parquet
python experiments/ml_sql_uret.py             # flink_jobs/detect_ml.sql
```

EDA notebook'unu baştan çalıştırmak isterseniz ham veri gerekir. Boyutu ~1,1 GB olduğu için repoya konmadı:

1. [CIC-IDS2017](https://www.unb.ca/cic/datasets/ids-2017.html) sayfasından `GeneratedLabelledFlows` arşivini indirin.
2. İçindeki `TrafficLabelling/` klasörünü `data/TrafficLabelling/` olarak yerleştirin (8 CSV dosyası).
3. `notebooks/01_spark_eda.ipynb` dosyasını çalıştırın.

## Çalıştırma

### Elle tek bir hat

```bash
./reset_topics.sh

# Flink job'ını gönder (ML; eşik kuralı için detect.sql)
docker compose exec jobmanager ./bin/sql-client.sh -f /opt/flink/jobs/detect_ml.sql

# Alarmları dinle
python alert_monitor.py --topic alerts --cikti results/alerts_flink.csv

# Trafiği başlat (10K kayıt/sn, 120 sn)
python producer.py --hiz 10000 --sure 120
```

Spark tarafı için Flink'i durdurup (`docker compose stop jobmanager taskmanager`) Spark kümesinde gönderilir, dinleyici için `--topic alerts_spark` kullanılır:

```bash
SPARK_WORKER_CORES=4 SPARK_WORKER_MEMORY=2560m docker compose -f docker-compose.spark.yml up -d --scale spark-worker=2
docker compose -f docker-compose.spark.yml exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --jars $(ls jars/spark/*.jar | sed 's#jars/spark#/opt/proje/jars#' | paste -sd, -) \
  --conf spark.cores.max=2 --conf spark.executor.cores=2 /opt/proje/spark_jobs/detect_spark.py \
  --master spark://spark-master:7077 --bootstrap kafka:29092 --tespit ml --paralellik 2 \
  --checkpoint /opt/proje/checkpoints/spark/elle
```

Driver arayüzü (stage, task, executor): http://localhost:4041 — Master arayüzü: http://localhost:8090

### Deneylerin tamamı

```bash
python experiments/kosucu.py --liste                          # deney matrisini göster
python experiments/kosucu.py --tespit ml --motor flink --deney 1 2 3 4 5  # Flink, ML hattı → results/deneyler_ml/
python experiments/kosucu.py --tespit ml --motor spark --deney 1 2 3 4 5  # Spark kümesi, ML hattı (Flink'i kendisi durdurur)
python experiments/kosucu.py --motor flink --deney 1                       # eşik kuralı → results/deneyler/
python experiments/hizli_ozet.py                              # koşuların özet tablosu
```

- Tek koşu: `--deney 1 --sec hiz1000_p1`. Bitmiş bir koşuyu tekrarlamak: `--yeniden`.
- `--hizli` süreleri 1/4'e indirir ve sonuçları ayrı bir `_hizli` klasörüne yazar.
- Yarıda kalan deney aynı komutla kaldığı yerden devam eder.

| # | Deney | Ayarlar |
| --- | --- | --- |
| 1 | Gecikme | hız 1K / 5K / 20K / 50K × paralellik 1 / 2 / 4 |
| 2 | Throughput | veri %25 / %100 × paralellik 1 / 2 / 4 / 8, sınırlı kaynak |
| 3 | Backpressure | 5K → 200K → azami hız rampası, paralellik 2 (Flink'te zincirsiz ikinci koşu) |
| 4 | Checkpoint | aralık 1 / 5 / 10 sn |
| 5 | Toparlanma | `temel` (hatasız) ve `olum` (60. sn'de işçi öldürülür) |

Her koşu `results/deneyler_ml/<motor>/d<no>/<koşu>/` (eşik kuralında `results/deneyler/...`) altına `meta.json`, alarm CSV'leri ve motor metriklerini yazar.

### Spark kümesinde ölçekleme (batch EDA hattı)

Aynı EDA hattı Docker'daki Spark standalone kümesinde 1 / 2 / 4 worker ile (yatay ölçekleme) ve tek JVM'de `local[2 / 4 / 8]` ile (dikey ölçekleme) koşulur. Ham CSV'ler `data/TrafficLabelling/` altında olmalı.

```bash
docker compose stop jobmanager taskmanager                    # CPU ve bellek ölçümü kirlenmesin
docker compose -f docker-compose.spark.yml up -d
python experiments/kume_benchmark.py                          # güçlü ölçekleme → results/kume_benchmark.json
python experiments/kume_benchmark.py --zayif                  # zayıf ölçekleme → results/kume_zayif.json
```

### Sonuçlar ve grafikler

```bash
jupyter notebook notebooks/06_sonuclar.ipynb
```

Notebook'un başındaki `TESPIT = "ml"` ML deneylerini (`results/deneyler_ml/`) okur ve grafikleri `*_ml.png` olarak yazar; `"kural"` eski eşik kuralı deneylerini.

| Deney | Grafik |
| --- | --- |
| Gecikme | ![](results/grafikler/d1_gecikme.png) |
| Throughput | ![](results/grafikler/d2_throughput.png) |
| Backpressure | ![](results/grafikler/d3_backpressure.png) |
| Checkpoint | ![](results/grafikler/d4_checkpoint.png) |
| Toparlanma | ![](results/grafikler/d5_toparlanma.png) |
| Spark güçlü ölçekleme | ![](results/grafikler/eda_olcekleme.png) |
| Spark zayıf ölçekleme | ![](results/grafikler/eda_zayif_olcekleme.png) |

## Ölçüm notları

- `results/deneyler/spark/` altındaki eski eşik kuralı koşuları Spark'ı bu makinede `local[n]` ile çalıştırdı; `results/deneyler_ml/` altındaki ML koşularında Spark de Docker'daki kümede.
- Gecikme `alarmın tüketiciye ulaştığı an − penceredeki son kaydın Kafka'ya giriş anı` olarak ölçülür. Flink için iki tüketici çalışır: `read_committed` (exactly-once bedeli dahil) ve `read_uncommitted` (saf işleme gecikmesi).
- Toparlanma süresinin büyük kısmı kaybın fark edilmesidir ve `heartbeat.timeout` ayarına bağlıdır (burada 10 sn).
- Spark'ta tam `countDistinct` akışta desteklenmediği için farklı port ve kaynak port sayıları HyperLogLog ile yaklaşık hesaplanır. Saldırı segmentinde Flink, Spark Streaming ve offline MLlib aynı 98 alarmı üretti (kararı değiştirmiyor). Spark'ın Kafka sink'i at-least-once'tır.
- Flink 2.2, pencere toplamasının ardından gelen join'i `WindowJoin`'e çevirmiyor; özellik tablosunun iki yarısı düz join + 10 dk state TTL ile birleşiyor.
