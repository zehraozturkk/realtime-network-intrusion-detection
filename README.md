# Flink ile Canlı Ağ Saldırısı İzleme

CIC-IDS2017 ağ akışları üzerinde **port tarama** ve **DoS (anormal bağlantı)** tespiti yapan bir akış işleme hattı. Aynı tespit mantığı hem **Apache Flink SQL** (ana motor) hem **Spark Structured Streaming** (karşılaştırma motoru) ile çalışır. İki motor aynı Kafka girdisi üzerinde dört ölçütte karşılaştırılır:

1. **Gecikme:** alarmın pencerenin son kaydından sonra ne kadar sürede tüketiciye ulaştığı
2. **Throughput ve backpressure:** azami işleme hızı, artan yük altındaki davranış
3. **Checkpoint:** checkpoint aralığının gecikmeye ve exactly-once bedeline etkisi
4. **Toparlanma:** bir işçi öldürüldüğünde fark etme ve toparlanma süresi, kayıp ya da çift alarm

## Mimari

```
CIC-IDS2017 CSV → 01 Spark batch (EDA + temizlik) → flows_100.parquet + esikler.json
                                                        │
                          producer.py (1K–200K+ kayıt/sn, her kayda ingest_ms)
                                                        ▼
                                    Kafka topic "flows" (8 partition)
                         ┌──────────────────────────┴───────────────────────────┐
          Flink SQL job (detect.sql)                    Spark Structured Streaming (detect_spark.py)
                         ▼                                             ▼
          Kafka "alerts" (exactly-once)                  Kafka "alerts_spark" (at-least-once)
                         └──────────────────────────┬───────────────────────────┘
                     alert_monitor.py + metrik toplayıcı → results/deneyler/
```

Kafka ortada olduğu için iki motor aynı girdiyi aynı hızda alır.

**Tespit kuralları** (1 dk tumbling pencere, event-time, 2 sn watermark):
- `PORT_SCAN`: kaynak IP başına 32768 altındaki farklı hedef port sayısı eşiği aşarsa
- `DOS`: (kaynak, hedef) çifti başına bağlantı sayısı eşiği aşarsa

Eşikler EDA'da etiketli veriden seçilir ve [results/esikler.json](results/esikler.json) dosyasına yazılır.

## Klasör yapısı

| Yol | İçerik |
| --- | --- |
| [docker-compose.yml](docker-compose.yml) | Flink 2.2 (1 JobManager + 2 TaskManager × 4 slot) ve Kafka 3.9 (KRaft, tek broker) |
| [reset_topics.sh](reset_topics.sh) | `flows`, `alerts` ve `alerts_spark` topic'lerini silip yeniden oluşturur |
| [docker-compose.spark.yml](docker-compose.spark.yml) | Spark standalone kümesi (1 master + N worker × 2 çekirdek), ölçekleme benchmark'ı için ayrı proje |
| [notebooks/01_spark_eda.ipynb](notebooks/01_spark_eda.ipynb) | Spark batch ile EDA, temizlik, eşik seçimi, parquet üretimi, pandas ile Spark kıyası, MLlib karar ağacı ile kural karşılaştırması |
| [notebooks/eda_hat.py](notebooks/eda_hat.py) | EDA benchmark'ı için ayrı süreçte çalışan hat |
| [notebooks/06_sonuclar.ipynb](notebooks/06_sonuclar.ipynb) | Deney çıktılarını Spark ile okuyup özetler, grafikleri `results/grafikler/` altına çizer |
| [producer.py](producer.py) | Parquet'teki akışları belirli bir hızda Kafka'ya basar (trafik simülasyonu) |
| [flink_jobs/detect.sql](flink_jobs/detect.sql) | Flink SQL tespit job'ı. `_kosu_*.sql` dosyaları her deney koşusunda kullanılan ayarların kaydıdır |
| [spark_jobs/detect_spark.py](spark_jobs/detect_spark.py) | Aynı mantığın Spark Structured Streaming sürümü |
| [alert_monitor.py](alert_monitor.py) | Alarm topic'ini dinler, her alarm için gecikmeyi CSV'ye yazar |
| [experiments/](experiments/) | Deney koşucusu (`kosucu.py`), metrik toplayıcı, ortak yardımcılar, hızlı özet, küme ölçekleme benchmark'ı (`kume_benchmark.py`) |
| [results/](results/) | EDA çıktıları ve deney sonuçları (`deneyler/` tam koşular, `deneyler_hizli/` deneme koşuları, `grafikler/` sonuç grafikleri, `kume_*.json` ölçekleme, `ml_karsilastirma.json` MLlib) |
| [docs/](docs/) | Proje planı ve yapılan işlerin ayrıntılı açıklaması |
| [jars/indir.sh](jars/indir.sh) | Flink Kafka SQL bağlayıcısını indirir |

## Kurulum

Gerekenler: Docker (en az 12 GB bellek ayrılmış), Python 3.11, Java 17+ (PySpark için).

```bash
# 1) Python ortamı
conda create -n bigdata python=3.11 -y && conda activate bigdata
pip install -r requirements.txt

# 2) Flink Kafka bağlayıcısı (repoda yok, ~10 MB)
./jars/indir.sh

# 3) Flink + Kafka
docker compose up -d
```

Flink arayüzü: http://localhost:8081, Kafka: `localhost:9092`.

### Veri

`data/flows_100.parquet` ve `data/flows_25.parquet` repoda bulunur (zamana göre sıralı, temizlenmiş akışlar). Producer ve deneyler için bunlar yeterli.

EDA notebook'unu baştan çalıştırmak isterseniz ham veri gerekir. Boyutu ~1,1 GB olduğu için repoya konmadı:

1. [CIC-IDS2017](https://www.unb.ca/cic/datasets/ids-2017.html) sayfasından `GeneratedLabelledFlows` arşivini indirin.
2. İçindeki `TrafficLabelling/` klasörünü `data/TrafficLabelling/` olarak yerleştirin (8 CSV dosyası).
3. `notebooks/01_spark_eda.ipynb` dosyasını çalıştırın.

## Çalıştırma

### Elle tek bir hat

```bash
./reset_topics.sh

# Flink job'ını gönder
docker compose exec jobmanager ./bin/sql-client.sh -f /opt/flink/jobs/detect.sql

# Alarmları dinle
python alert_monitor.py --topic alerts --cikti results/alerts_flink.csv

# Trafiği başlat (10K kayıt/sn, 120 sn)
python producer.py --hiz 10000 --sure 120
```

Spark tarafı için Flink job'ı yerine `python spark_jobs/detect_spark.py --paralellik 2 --trigger 1`, dinleyici için `--topic alerts_spark` kullanılır.

### Deneylerin tamamı

```bash
python experiments/kosucu.py --liste                          # deney matrisini göster
python experiments/kosucu.py --motor flink --deney 1 2 3 4 5  # Flink, tüm deneyler
python experiments/kosucu.py --motor spark --deney 1 2 3 4 5  # Spark, tüm deneyler
python experiments/hizli_ozet.py                              # koşuların özet tablosu
```

- Tek koşu: `--deney 1 --sec hiz1000_p1`. Bitmiş bir koşuyu tekrarlamak: `--yeniden`.
- `--hizli` süreleri 1/4'e indirir ve sonuçları `results/deneyler_hizli/` altına yazar.
- Yarıda kalan deney aynı komutla kaldığı yerden devam eder.

| # | Deney | Ayarlar |
| --- | --- | --- |
| 1 | Gecikme | hız 1K / 5K / 20K / 50K × paralellik 1 / 2 / 4 |
| 2 | Throughput | veri %25 / %100 × paralellik 1 / 2 / 4 / 8, sınırlı kaynak |
| 3 | Backpressure | 5K → 200K → azami hız rampası, paralellik 2 (Flink'te zincirsiz ikinci koşu) |
| 4 | Checkpoint | aralık 1 / 5 / 10 sn |
| 5 | Toparlanma | `temel` (hatasız) ve `olum` (60. sn'de işçi öldürülür) |

Her koşu `results/deneyler/<motor>/d<no>/<koşu>/` altına `meta.json`, alarm CSV'leri ve motor metriklerini yazar. Ayrıntılar [docs/rapor_persembe_cuma.md](docs/rapor_persembe_cuma.md) dosyasında.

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

- Gecikme `alarmın tüketiciye ulaştığı an − penceredeki son kaydın Kafka'ya giriş anı` olarak ölçülür. Flink için iki tüketici çalışır: `read_committed` (exactly-once bedeli dahil) ve `read_uncommitted` (saf işleme gecikmesi).
- Toparlanma süresinin büyük kısmı kaybın fark edilmesidir ve `heartbeat.timeout` ayarına bağlıdır (burada 10 sn).
- Spark'ta tam `countDistinct` akışta desteklenmediği için port taramada HyperLogLog kullanılır. Kafka sink'i at-least-once'tır.
