# Perşembe–Cuma (26–27 Kasım) işleri: ne yapıldı, neden, nasıl

Bu belge plandaki Perşembe ve Cuma maddelerinin her biri için ne yapıldığını, neden o şekilde yapıldığını ve nasıl çalıştığını açıklıyor. Yolda çıkan hatalar ve ölçüm bulguları da ayrı bölümlerde. Sonundaki "Cumartesi için" bölümü deneyleri koşturma komutlarını veriyor.

Plandaki karşılıkları:

| Gün | Plandaki madde | Durum | Dosya |
| --- | --- | --- | --- |
| Per | Producer'a etiket alanı | Yapıldı | `producer.py` |
| Per | `detect.sql`'e exactly-once ve saldırı payı | Yapıldı | `flink_jobs/detect.sql` |
| Per | Kurulacaklar: ek paketler, Flink Kafka bağlayıcısı | Yapıldı | `jars/`, conda `bigdata` |
| Per | (eksikti) `producer.py`, `detect.sql`, `alert_monitor.py` | Sıfırdan yazıldı | proje kökü |
| Cum | `detect_spark.py` (04) | Yapıldı | `spark_jobs/detect_spark.py` |
| Cum | Deney koşucusu ve metrik toplayıcı (05) | Yapıldı | `experiments/` |
| — | Docker yığınının deneylere uygun hale getirilmesi | Yapıldı | `docker-compose.yml`, `reset_topics.sh` |

> Not: Plan `producer.py`, `detect.sql` ve `alert_monitor.py` için "yazıldı" diyordu, ama proje klasöründe bu dosyalar yoktu (yalnızca `kafka_test.py` vardı). Bu yüzden üçü de sıfırdan, planda tarif edilen davranışla yazıldı.

Tüm bileşenler uçtan uca denendi (bkz. Bölüm 9). Bu denemelerin sayıları **deneme** sayılarıdır (`--hizli`, süreler 1/4); rapordaki sonuçlar Cumartesi koşulacak tam deneylerden gelmeli.

---

## 1. Kurulumlar

### 1.1 `confluent-kafka` Python paketi
- **Ne:** `conda install -n bigdata -c conda-forge python-confluent-kafka` (pyarrow ve psutil zaten kuruluydu).
- **Neden:** Ortamda yalnızca `kafka-python` vardı. O kütüphane saf Python olduğu için saniyede birkaç on bin mesajda tıkanır. Plandaki 50K kayıt/sn hızına ve backpressure deneyindeki daha yüksek hızlara ancak C kütüphanesi librdkafka'yı kullanan `confluent-kafka` çıkabilir. Ayrıca alarm tüketicisinde `isolation.level` (read_committed / read_uncommitted) ayarı gerekiyordu; bu ayar exactly-once'ı ölçmenin yolu.
- **Sonuç:** Producer 20K/sn hedefinde saniyede tam 20.000 kayıt basıyor. Azami hızda yaklaşık 650K–1M kayıt/sn'ye çıkabiliyor, yani hiçbir deneyde darboğaz producer olmuyor.

### 1.2 Flink Kafka SQL bağlayıcısı
- **Ne:** `jars/flink-sql-connector-kafka-5.0.0-2.2.jar` Maven Central'dan indirildi.
- **Neden:** Flink imajında Kafka bağlayıcısı yok. 5.0.0-2.2 sürümü Flink 2.2 için yayımlanmış sürüm (Maven'da var olduğu doğrulandı).
- **Nasıl:** `docker-compose.yml`'de `./jars` klasörü container'da `/opt/flink/lib/ek` altına bağlandı. Flink `lib/` altındaki jar'ları alt klasörler dahil classpath'e aldığı için ayrıca kopyalamaya gerek kalmıyor.

### 1.3 Spark Kafka paketi
- `spark-sql-kafka-0-10_2.13:4.2.0`. `detect_spark.py` bunu `spark.jars.packages` ile ilk çalıştırmada indiriyor (ortamdaki PySpark 4.2.0 olduğu için sürüm otomatik eşleşiyor).

---

## 2. `docker-compose.yml`: neler değişti, neden

| Değişiklik | Neden |
| --- | --- |
| `jars/`, `flink_jobs/`, `checkpoints/` klasörleri JobManager ve TaskManager'lara bağlandı | Bağlayıcı jar'ı, SQL dosyaları ve checkpoint'ler host'ta dursun. Checkpoint'ler `checkpoints/<koşu>/` altında görülebilir ve boyutları ölçülebilir |
| TaskManager **2 adet × 4 slot** (önce 1 × 2 slot) | Plan paralellik 1/2/4/8 istiyor, 2 slotla en fazla 2 olabilirdi. Toparlanma deneyinde birini öldürünce job'ın diğerinde devam edebilmesi için de iki işçi gerekli |
| `taskmanager.memory.process.size: 2560m` | 4 slot için 2 GB dar. 2 × 2,5 GB + JobManager 1,6 GB + Kafka, Docker'a ayrılan 12 GB'a sığıyor |
| `heartbeat.interval: 2000`, `heartbeat.timeout: 10000` | Varsayılan zaman aşımı 50 sn. Öldürülen bir işçi ancak 50 sn sonra fark edilir ve toparlanma süresinin neredeyse tamamı bu bekleme olurdu. 10 sn ile ölçüm, Flink'in kendi toparlanmasını gösteriyor. **Raporda belirtilmeli: toparlanma süresi büyük ölçüde bu ayara bağlı** |
| `restart-strategy: fixed-delay` (1 sn, 1000 deneme) | Bir hata olunca job kendiliğinden yeniden başlasın (toparlanma deneyi bunu ölçüyor) |
| `execution.checkpointing.dir` | Checkpoint'ler bağlanan klasöre yazılsın |
| `metrics.fetcher.update-interval: 1000` | **Testte bulundu:** REST API metrikleri varsayılan olarak 10 sn'de bir tazeleniyor. Saniyelik ölçümler 10 sn boyunca aynı kalıp sonra sıçrıyor ve sahte "gerileme" tepeleri oluşuyordu. 1 sn'ye indirildi |
| `web.backpressure.refresh-interval: 5000` | Backpressure örneklemesi 5 sn'de bir tazelensin |
| TaskManager'a `restart: unless-stopped` | **Testte bulundu:** Hatalı bir job iptal edilirken Kafka bağlayıcısı FATAL hata verdi ve Flink iki TaskManager JVM'ini de kapattı. Bu politikayla kendiliğinden ölen container geri geliyor. `docker kill` ile **bilerek** öldürülen container'a uygulanmıyor, yani toparlanma deneyini bozmuyor |
| Kafka: `KAFKA_TRANSACTION_MAX_TIMEOUT_MS: 900000` | Flink exactly-once sink'inin işlem zaman aşımı (10 dk) broker'ın izin verdiği en yüksek değerin altında kalmalı, yoksa job açılmaz |

### `reset_topics.sh`
- `flows` (8 partition), `alerts` ve `alerts_spark` topic'lerini silip yeniden oluşturur.
- **Neden:** Her deney koşusu boş topic'lerle başlamalı. Önceki koşunun kayıtları kalırsa motor onları da işler, gecikme ve throughput ölçümü kirlenir. Silme asenkron olduğu için betik topic'ler gerçekten silinene kadar bekliyor.

---

## 3. `producer.py` (02): trafik simülasyonu + etiket alanı

### Ne yapıyor
`data/flows_100.parquet` (ya da `flows_25`) dosyasını okuyup her akışı JSON olarak Kafka `flows` topic'ine istenen hızda basıyor. Her kayıttaki alanlar:

| Alan | Anlamı | Neden |
| --- | --- | --- |
| `seq` | Global sıra numarası | Kayıp/çift kontrolü; alarmda `max_seq` olarak taşınıyor |
| `event_ms` | Akışın gerçek zaman damgası (epoch ms, UTC) | Motorlarda event-time ve watermark bunun üstüne kuruluyor |
| `src_ip, dst_ip, dst_port, protocol, syn` | Akış bilgisi | Kuralların girdisi |
| **`label`, `is_portscan`, `is_dos`** | **Gerçek etiket (plandaki "etiket alanı")** | Alarmın doğru mu yanlış mı olduğunu ölçmek için. **Kurallar bu alanları kullanmıyor**, sadece alarma "saldırı payı" olarak yazılıyor |
| `ingest_ms` | Kaydın Kafka'ya verildiği an | Gecikme = alarm anı − ingest_ms |

`is_portscan` = etiket `PortScan`, `is_dos` = etiket içinde "dos" geçiyor (DoS Hulk/GoldenEye/slowloris/Slowhttptest ve DDoS). Bu tanımlar 01_spark_eda'daki etiketleme ile aynı.

### Önemli tasarım kararları

1. **Segment seçeneği (`--segment tum | saldiri | yogun`).**
   *Neden:* Veri pazartesiden başlıyor ve pazartesi tamamen BENIGN. 90 sn'lik bir deney 1K–10K/sn hızla pazartesinin içinde kalır ve hiç alarm üretmez; gecikme de ölçülemez. Verinin zaman çizelgesi incelendi: Hulk DoS Çarşamba 07:43–08:07, PortScan Cuma 10:05–12:23, DDoS Cuma 12:56–13:16 (UTC).
   - `saldiri`: DoS ve PortScan içeren dilimler, ~896K kayıt
   - `yogun`: yalnızca alarm üreten dakikalar ve çevresi, ~648K kayıt. Deneyler 1, 3, 4 ve 5 bunu kullanıyor
   - `tum`: tüm hafta, throughput deneyi (2) için

2. **Döngüde event-time kaydırma (`--dongu`, varsayılan açık).**
   *Neden:* Yüksek hızda segment birkaç saniyede biter. Başa sarıp aynı zaman damgalarını tekrar göndermek event-time'ı geri götürür; motorlar bu kayıtları "geç" sayıp atar. Bunu önlemek için her turda `event_ms`'e "segment süresi + 1 saat" (dakikaya hizalı) ekleniyor. Böylece zaman hep ileri gidiyor, pencere sınırları ve etiketler aynı kalıyor.

3. **Deterministik girdi.** `hız × süre` ya da `--adet` verildiğinde producer tam o kadar kayıt gönderiyor. Hıza yetişemezse süre uzuyor ama gönderilen kayıtlar aynı kalıyor. *Neden:* Toparlanma deneyinde "temel" ve "ölüm" koşuları birebir aynı girdiyi almalı ki aradaki alarm farkı yalnızca hatadan kaynaklansın.

4. **Hız kademeleri (`--kademe 5000:40,10000:40,...,0:40`).** Backpressure deneyi için hız kademeli artıyor. `0` "olabildiğince hızlı" demek.

5. **Anahtarsız (null key) gönderim.** Kafka kayıtları partition'lara dengeli dağıtıyor. *Neden:* `src_ip` ile anahtarlansaydı Hulk saldırganının 230K akışı tek partition'a düşer ve kaynak tarafında yapay bir dengesizlik oluşurdu. Motorlar zaten `src_ip`'ye göre kendi içlerinde yeniden gruplıyor.

6. **Hız denetimi.** Her döngüde "şu ana kadar gönderilmesi gereken" ile "gönderilen" arasındaki fark kadar kayıt basılıyor. `--log` saniyelik gerçek hızı CSV'ye yazıyor; deneylerde producer'ın hedefi tutturup tutturmadığı bu dosyadan doğrulanabiliyor.

7. **Hız için önceden hazırlanmış JSON.** Satırların değişmeyen kısmı yüklemede bir kez metne çevriliyor, gönderimde yalnızca `seq`, `event_ms` ve `ingest_ms` ekleniyor. Bu, kayıt başına `json.dumps` çağırmaktan birkaç kat hızlı.

---

## 4. `flink_jobs/detect.sql` (03): ana motor

### Ne yapıyor
- **Kaynak:** Kafka `flows`, JSON. `ts = TO_TIMESTAMP_LTZ(event_ms)`, watermark `ts − 2 sn`.
- **Pencere:** 1 dk TUMBLE (pencere uzunluğunun gerekçesi EDA'da: zaman damgalarının %81'inde saniye yok).
- **PORT_SCAN:** kaynak IP başına 32768 altındaki farklı hedef port sayısı > 500 (`COUNT(DISTINCT ...)`, tam sayım).
- **DOS:** (kaynak, hedef) başına bağlantı sayısı > 2000.
- Eşikler `results/esikler.json` ile aynı (EDA'da seçildi).
- **Çıktı:** Kafka `alerts`, exactly-once.

### Exactly-once (plandaki madde)
- **Ne:** `'sink.delivery-guarantee' = 'exactly-once'`, checkpoint modu `EXACTLY_ONCE`, aralık 5 sn, işlem zaman aşımı 10 dk.
- **Neden:** Toparlanma deneyinde çift alarmı ölçebilmek için. At-least-once'ta işçi çökünce son checkpoint'ten sonraki alarmlar yeniden yazılır, tüketici aynı alarmı iki kez görür.
- **Nasıl çalışıyor:** Flink alarmları bir Kafka işleminin (transaction) içinde yazıyor ve işlemi ancak checkpoint tamamlanınca commit ediyor. `read_committed` okuyan tüketici commit edilmemiş alarmları görmüyor. Çöküşte yarım kalan işlem iptal ediliyor ve job son checkpoint'ten devam ediyor; böylece her alarm tam bir kez görünüyor.
- **Bedeli:** Alarm ancak bir sonraki checkpoint'te görünür, yani gecikmeye en fazla bir checkpoint aralığı eklenir. Bu bedel ölçülüyor (bkz. `alert_monitor.py`'deki iki izolasyon seviyesi).

### Saldırı payı (plandaki madde)
- **Ne:** Her alarma penceredeki akışların etiket payları yazılıyor: `attack_share` (alarm türüne uyan pay: PORT_SCAN için PortScan, DOS için DoS payı), ayrıca `portscan_share` ve `dos_share`. Ek olarak `n_flows`, `value` (farklı port ya da bağlantı sayısı), `max_ingest_ms`, `max_seq`, `window_start`.
- **Neden:** Plandaki karar "Flink alarma penceredeki saldırı payını yazar, precision/recall 06'da Spark ile hesaplanır". Tespit motorda kalıyor, değerlendirme analizde yapılıyor; sürücüde tespit yok. 06'da pay ≥ 0,5 olan alarm doğru (TP) sayılabilir. Kaçırılan pencereler (FN) için 01'deki pencere tablosu ile birleştirilir.

### Testte bulunan ve düzeltilen hata: iki INSERT, iki sink
- **Belirti:** İlk denemede hiç PORT_SCAN alarmı gelmedi, 12 checkpoint'in 7'si başarısız oldu ve job yeniden başladı. Hata: `Found duplicate transactionalIdPrefix for multiple Kafka sinks`.
- **Neden:** Kurallar `EXECUTE STATEMENT SET` içinde iki ayrı `INSERT INTO alerts` olarak yazılmıştı. Flink her INSERT için ayrı bir Kafka sink açıyor; ikisi aynı transactional-id önekini kullanınca birbirinin işlemlerini düşürüyor (fencing).
- **Düzeltme:** İki kural `UNION ALL` ile **tek bir INSERT**'te birleştirildi, böylece tek sink var. Ayrıca deney koşucusu her koşuya ayrı bir önek veriyor (önceki job'ların askıda kalan işlemleriyle çakışmasın diye).
- **Yan etki:** Hatalı job iptal edilirken bağlayıcı FATAL hata verdi ve iki TaskManager da kapandı. Bu yüzden compose'a `restart: unless-stopped` eklendi (Bölüm 2). Düzeltilmiş job'ın iptali TaskManager'ları etkilemiyor; birçok kez denendi.

### Diğer ayarlar
- `table.local-time-zone = UTC`: Spark da UTC kullanıyor; pencere başlangıçları iki motorda aynı metin olsun, alarmlar birebir eşleştirilebilsin.
- `table.exec.source.idle-timeout = 5 s`: bir partition bir süre veri almazsa watermark'ı tutmasın.
- `RETAIN_ON_CANCELLATION`: iptal edilen job'ın checkpoint'i silinmesin (boyutu sonradan incelenebilsin).

---

## 5. `alert_monitor.py`: alarm tüketicisi ve gecikme ölçümü

- **Ne:** Alarm topic'ini dinleyip her alarmı ve gecikmesini CSV'ye yazıyor.
- **Gecikme tanımı:** `latency_ms = alarmın tüketiciye ulaştığı an − max_ingest_ms`. `max_ingest_ms` penceredeki **son** kaydın Kafka'ya giriş anı.
  *Neden son kayıt:* Bir pencere alarmı pencerenin son kaydı gelmeden üretilemez. İlk kayıttan ölçülseydi, gecikmeye pencerenin simülasyondaki süresi de girerdi ve bu süre tamamen replay hızına bağlı. Son kayıttan ölçülen süre üç bileşenden oluşuyor: watermark beklemesi, motorun işleme süresi ve (exactly-once'ta) commit beklemesi.
- **İki izolasyon seviyesi:**
  - `read_committed` (varsayılan): gerçek bir tüketicinin göreceği uçtan uca gecikme.
  - `read_uncommitted`: alarm Kafka'ya yazıldığı an görünüyor; motorun saf işleme gecikmesi.
  - Koşucu Flink için ikisini birden çalıştırıyor. Aradaki fark exactly-once'ın gecikme bedelini doğrudan gösteriyor. Spark işlem kullanmadığı için onda tek tüketici yeterli.
- Kafka kaydının kendi zaman damgasından da bir gecikme (`kafka_latency_ms`) yazılıyor; bu, alarmın Kafka'ya yazıldığı an.
- Saatler: `ingest_ms` ve alarm anı aynı makinede (host saati) alındığı için saat kayması yok.

---

## 6. `spark_jobs/detect_spark.py` (04): karşılaştırma motoru

### Ne yapıyor
Flink job'ıyla aynı mantık: Kafka `flows` → JSON → `event_ms` üzerinden event-time → 2 sn watermark → 1 dk pencere → aynı iki kural → Kafka `alerts_spark`, aynı JSON alanları (`engine = "spark"`). Eşikler `results/esikler.json`'dan okunuyor. `local[n]` ve `spark.sql.shuffle.partitions = n`: Flink'teki paralellikle eşit.

### Testte bulunan önemli sorun: kaynağın iki kez okunması
- **Belirti:** İlk sürümde iki kural ayrı `groupBy` ile hesaplanıp `union` ile birleştiriliyordu. 1M kayıt basıldığı halde batch'lerdeki `numInputRows` toplamı 2.000.000 çıktı.
- **Neden:** Structured Streaming'de bir akıştan çıkan her dal Kafka'yı kendisi tarar. Bu hem Spark'a gereksiz iki kat iş yüklüyor hem de throughput ölçümünü iki kat şişiriyordu. Flink planlayıcısı ise kaynağı tek sefer okuyup paylaşıyor; yani karşılaştırma adil olmazdı.
- **Düzeltme:** Tek okumalı, iki aşamalı zincir:
  1. `(pencere, src_ip, dst_ip)` başına bağlantı sayısı ve hedef portların **HLL taslağı** (`hll_sketch_agg`)
  2. `(pencere, src_ip)` başına bu taslakların birleşimi (`hll_union_agg`), yani farklı port sayısı. Aynı aşamada bağlantı sayısı > 2000 olan hedefler DOS adayı olarak listeleniyor.
  3. Sonra durumsuz bir `explode` ile PORT_SCAN ve DOS alarm satırları üretiliyor.
- **Sonuç:** Okunan kayıt = basılan kayıt. Batch süreleri 0,5–0,8 sn'ye indi ve Spark 50K/sn'ye yetişiyor.

### `approx_count_distinct` yerine HLL taslakları: neden?
- Planda `approx_count_distinct` yazıyordu; gerekçe aynı kaldı: **Structured Streaming'de `countDistinct` (tam farklı sayım) desteklenmiyor.**
- `approx_count_distinct` de HyperLogLog'dur, ama sonucu bir sayıdır ve iki aşamalı zincirde birleştirilemez. `hll_sketch_agg` ise birleştirilebilir bir taslak (sketch) üretir. Tek okumalı zincir ancak böyle kurulabiliyor. Matematik aynı (HLL), yalnızca birleştirilebilir biçimi kullanılıyor.
- **Doğruluk:** Aynı veride Flink (tam sayım) ile Spark (HLL) port sayıları ~900 civarında en fazla 12 farklı çıktı (~%1,3). Eşik 500 olduğu için hiçbir alarm kararı değişmedi: iki motor **birebir aynı 62 alarmı** üretti. Eşiğe çok yakın pencerelerde fark olabileceği raporun Kısıtlar bölümüne yazılmalı.

### Diğer farklar (raporda belirtilmeli)
- **Çıktı garantisi:** Spark'ın Kafka sink'i at-least-once. Checkpoint'ten dönüşte son batch yeniden yazılabilir, yani çift alarm mümkün. Toparlanma deneyi bunu ölçüyor.
- **Mikro-batch:** Bir pencere, watermark onu geçtikten *sonraki* batch'te yazılıyor; gecikmeye 1–2 trigger aralığı ekleniyor. Plandaki "trigger aralığının etkisi" ölçümü bu.
- **Checkpoint:** Spark her mikro-batch'te offset ve commit log'u yazıyor. Deney 4'te Flink'in checkpoint aralığına karşılık Spark'ın trigger aralığı (1/5/10 sn) değiştiriliyor.

### Metrikler (`--metrik`)
Bir `StreamingQueryListener` her batch bitince `lastProgress`'i JSON satırı olarak dosyaya yazıyor: `inputRowsPerSecond`, `processedRowsPerSecond`, `durationMs` (addBatch, walCommit, commitOffsets...), state satır sayısı ve belleği, watermark.

### Testte bulunan hata: kapatma
`SIGTERM` işleyicisi `q.stop()`'u py4j çağrısı sürerken çağırınca "reentrant call" hatası çıkıyordu. İşleyici artık yalnızca bir bayrak koyuyor; durdurma ana döngüde yapılıyor ve süreç temiz çıkıyor (çıkış kodu 0).

---

## 7. `experiments/` (05): deney koşucusu ve metrik toplayıcı

### Dosyalar
| Dosya | Görevi |
| --- | --- |
| `ortak.py` | Docker/Kafka/Flink REST yardımcıları. Flink job gönderimi: `detect.sql`'in `SET` satırlarını koşuya göre değiştirip `sql-client` ile gönderiyor |
| `metrik_toplayici.py` | Flink REST'ten metrik, backpressure, checkpoint ve job durumu; Kafka uç offset'i; Spark progress'inin CSV'ye düzleştirilmesi |
| `kosucu.py` | 5 deneyin matrisi ve her koşunun yönetimi |
| `hizli_ozet.py` | Koşu sonrası tek satırlık kontrol tablosu (asıl analiz 06'da) |

### Bir koşu nasıl ilerliyor
1. Flink kümesi eksikse container'ları başlat, eski job'ları iptal et.
2. Topic'leri sıfırla, koşuya özel checkpoint klasörünü temizle.
3. (Deney 2) Veriyi önce Kafka'ya yükle.
4. Motoru başlat. Flink'te tüm görevler RUNNING olana kadar beklenir; Spark'ta JVM açılıp ilk batch bitene kadar. *Neden:* Açılış süresi gecikme ölçümüne karışmasın.
5. Alarm tüketicilerini ve metrik toplayıcıyı başlat.
6. Producer'ı çalıştır. Deney 5'te belirlenen saniyede işçiyi öldür.
7. Producer bitince **motor Kafka'daki her şeyi işleyene kadar bekle** ve bu süreyi `yetisme_sn` olarak kaydet. Sonra son alarmlar için birkaç checkpoint/trigger aralığı daha bekle.
8. Job'ı kapat, `meta.json` yaz.

Koşular `results/deneyler/<motor>/d<no>/<koşu>/` altına yazılıyor. Bitmiş koşu tekrar koşulmuyor, böylece yarıda kalan bir deney aynı komutla kaldığı yerden devam ediyor.

### Deney matrisi (plana göre)
| # | Koşular | Neden böyle |
| --- | --- | --- |
| 1 Gecikme | hız 1K/5K/20K/50K × paralellik 1/2/4, en az 90 sn **ve en az 150K kayıt**, segment `yogun` | 1K/sn'de 90 sn yalnızca ~90K kayıt eder ve birkaç alarm çıkar; yüzdelik dilimler anlamsızlaşır. Bu yüzden 1K/sn koşusu 150 sn sürüyor |
| 2 Throughput | veri %25/%100 × paralellik 1/2/4/8; veri önce Kafka'ya yüklenip job sonra açılıyor | Motorun azami işleme hızını ölçmenin standart yolu. Canlı producer hızı ölçümü sınırlamasın diye |
| 3 Backpressure | 5K→10K→20K→50K→100K→200K→**azami**, her kademe 40 sn, paralellik 2 (+ Flink'te zincirlemesi kapalı ikinci koşu) | Azami kademe sonradan eklendi: denemede Flink paralellik 2'de 200K/sn'ye bile yetişti ve backpressure oluşmadı (Bölüm 8) |
| 4 Checkpoint | aralık 1/5/10 sn, 10K/sn, 120 sn | Spark'ta karşılığı trigger aralığı (her batch bir checkpoint) |
| 5 Toparlanma | 10K/sn, 1,8M kayıt; `temel` (hatasız) + `olum` (60. sn'de işçi öldürülüyor) | Aynı girdi: alarm farkı = hatanın etkisi (kayıp/çift) |

### Toplanan metrikler ve plandaki karşılıkları
| Plandaki ölçüm | Nereden |
| --- | --- |
| Gecikme p50/p95/p99 | `alerts.csv` (committed) ve `alerts_uncommitted.csv` |
| Flink throughput, toplam süre | `flink_metrik.csv` → kaynak `numRecordsOut` |
| Flink backpressure, busy/backpressured ms | `flink_backpressure.csv` (`/backpressure`), `flink_metrik.csv` (`busyTimeMsPerSecond`, `backPressuredTimeMsPerSecond`) |
| Kafka consumer lag | Flink: `pendingRecords`; her iki motor: `kafka_uc.csv` (Kafka'ya yazılan toplam) − işlenen toplam |
| Flink checkpoint süresi ve boyutu | `flink_checkpoint.csv` (her checkpoint için `end_to_end_duration`, `checkpointed_size`) |
| Spark `processedRowsPerSecond`, `inputRowsPerSecond`, batch süresi, commit log | `spark_metrik.csv` |
| Toparlanma süresi, kayıp/çift alarm | `meta.json` olayları (`isci_olduruldu`, `job_bozuldu`, `job_toparlandi`, `checkpointten_donus`), `flink_durum.csv`; temel koşuyla karşılaştırma |

### İşçi öldürme
- **Flink:** pencere toplama görevini çalıştıran TaskManager REST'ten bulunuyor (uç nokta doğrudan container adını veriyor) ve `docker kill` ile öldürülüyor. Durum 0,25 sn çözünürlükle izleniyor. 30 sn sonra container `docker start` ile geri getiriliyor, böylece sonraki koşular yine 8 slot buluyor.
- **Spark:** sürücü süreci `SIGKILL` ile öldürülüyor (temiz kapanış yok), aynı checkpoint klasörüyle hemen yeniden başlatılıyor. Veri içeren ilk batch toparlanma anı sayılıyor. Bu süreye JVM açılışı da giriyor; Flink'te ise yalnızca görevler yeniden dağıtılıyor. Raporda bu asimetri belirtilmeli.

---

## 8. Denemelerde çıkan, raporda yer alması gereken bulgular

Aşağıdaki sayılar kısa deneme koşularından alındı ve yalnızca bulguları göstermek için burada. Rapordaki sayılar tam deneylerden gelmeli.

1. **İki motor aynı alarmları üretiyor.** Aynı 1M kayıtta Flink ve Spark birebir aynı 62 alarmı verdi (51 DOS, 11 PORT_SCAN); anahtarla eşleştirmede fark 0. Throughput denemesinde (%25 veri) ikisi de 37 alarm verdi.

2. **Exactly-once'ın gecikme bedeli görünüyor.** 50K/sn denemesinde alarmın Kafka'ya yazılma gecikmesi 0,5–0,9 sn, `read_committed` tüketiciye ulaşması 2–3 sn sürdü (5 sn checkpoint). Checkpoint 1 sn'de committed p50 ≈ 2,2 sn, uncommitted p50 ≈ 1,8 sn.

3. **Exactly-once çalışıyor (deneme).** TaskManager öldürülen koşuda `read_committed` tüketici 31 alarm gördü; hatasız "temel" koşu da 31 alarm verdi, yani 0 kayıp ve 0 çift. Aynı koşuda `read_uncommitted` tüketici 32 alarm gördü: checkpoint'ten dönüşte yeniden işlenen bir alarm, sonradan iptal edilen işlemde ikinci kez görünüyor. Exactly-once'ın tam olarak engellediği şey bu. (Rampa denemesinde de committed 1057, uncommitted 1063: iptal anında açık kalıp geri alınan işlemin alarmları.)

4. **Toparlanma süresi.** Flink: öldürmeden ~9–12 sn sonra job yeniden RUNNING oldu. Bunun çoğu kaybın fark edilmesi (heartbeat zaman aşımı 10 sn), yeniden başlatma ~3 sn. 4 numaralı checkpoint'ten dönüldü. Spark: SIGKILL'den ~11 sn sonra veri işliyordu (çoğu JVM açılışı).

5. **Gecikmenin replay hızına bağlı olması (veri kaynaklı).** Kayıtların %81'inde saniye yok, yani bir dakikanın kayıtlarının çoğu `hh:mm:00` damgalı. Watermark (ts − 2 sn) bir pencereyi ancak sonraki dakikanın saniyeli kayıtları geldiğinde kapatabiliyor. Bu bekleme duvar saatinde kayıt hızına bağlı: düşük hızda uzun, yüksek hızda kısa. Bu nedenle 5K/sn'de bile saf işleme gecikmesi 3–4 sn çıktı. Raporun Kısıtlar bölümündeki "dakika çözünürlüklü zaman damgası" maddesi bu etkiyle birlikte açıklanmalı.

6. **Backpressure bu hatta neden "ok" kalıyor.** Paralellik 2'de Flink 200K/sn'ye kadar yetişti. Azami hızda (~650K/sn) zincirli job 370–540K/sn işleyip geride kaldı (`pendingRecords` 2,9M'ye kadar çıktı). Buna rağmen `/backpressure` seviyesi hep "ok". *Neden:* Darboğaz kaynağın kendisi (Kafka okuma + JSON çözme). Backpressure, bir görevi yavaşlatan bir **alt** görev olduğunda ölçülür; en yavaş halka kaynaksa onu yavaşlatan bir alt görev yoktur. Bu durumda darboğazın dürüst göstergesi kaynağın busy time'ı (1000 ms/sn) ve Kafka gerisi. Zincirlemesi kapalı koşu daha fazla iş parçacığına bölündüğü için ~640K/sn'ye çıktı ve neredeyse yetişti.

7. **Spark backpressure'da geride kalıyor.** Aynı rampada producer bittikten sonra Spark'ın Kafka'daki kuyruğu bitirmesi 24 sn sürdü (Flink ~0). Spark'ta `offsets_behind` metriği burada hep 0 çıkıyor, çünkü `maxOffsetsPerTrigger` olmadan her batch zaten en son offset'e kadar okuyor. Gerileme `kafka_uc.csv` ile işlenen toplamın farkından ve `yetisme_sn`'den okunmalı.

8. **Flink'in `...PerSecond` metrikleri 60 sn'lik kayan ortalama.** Ani hızı değil ortalamayı gösteriyor. Anlık hız için kaynak `numRecordsOut` sayacının saniyelik farkı kullanılmalı (06'da).

9. **Tür karışması.** Cuma 12:23'te 172.16.0.1 → 192.168.10.50 için bir DOS alarmı çıktı ama `attack_share = 0,0`. O pencere aslında PortScan trafiği: tarayıcı tek hedefe 4005 bağlantı açıyor. 06'da doğruluk hesaplanırken bu alarm "yanlış tür" olarak ayrıca ele alınmalı (01'de DoS eşiği seçilirken port tarama pencereleri hariç tutulmuştu).

---

## 9. Nasıl doğrulandı

| Test | Sonuç |
| --- | --- |
| Producer 20K/sn, 100K kayıt | Saniyede tam 20.000, 5,0 sn |
| Producer azami hız | ~1M/sn (300K kayıt); rampa son kademesinde ~650K/sn sürekli |
| Flink uçtan uca, 1M kayıt, 50K/sn | 62 alarm, 10/10 checkpoint başarılı |
| Flink job iptali sonrası TaskManager'lar | Ayakta (birçok kez) |
| Spark uçtan uca, aynı girdi | Aynı 62 alarm; okunan kayıt = basılan kayıt; temiz kapanış |
| Koşucu: her deney tipi, iki motorda (kısa mod) | Hepsi `tamam` (d1, d2, d3, d3-zincirsiz, d4, d5 temel/ölüm) |
| Toparlanma, Flink ve Spark | İşçi öldürüldü, job toparlandı, olaylar kaydedildi |

Deneme koşularının çıktıları `results/deneyler_hizli/` altında duruyor (kısa sürelerle, yalnızca kontrol için). `results/deneyler/` gerçek deneyler için boş bırakıldı.

---

## 10. Cumartesi için: deneyleri koşturma

Docker yığını yeni ayarlarla şu an çalışıyor (2 TaskManager, 8 slot). Bilgisayar yeniden başlarsa proje klasöründe `docker compose up -d`.

```bash
cd ~/"Documents/Yüksek Lisans/büyük veri/proje"
conda activate bigdata

python experiments/kosucu.py --liste                          # matris
python experiments/kosucu.py --motor flink --deney 1 2 3 4 5  # Flink, tümü (~1,5–2 saat)
python experiments/hizli_ozet.py                              # kontrol tablosu
python experiments/kosucu.py --motor spark --deney 1 2 3 4 5  # Pazar: Spark
```

- Yalnızca bir koşu: `--deney 1 --sec hiz1000_p1`. Bir koşuyu tekrarlamak: `--yeniden`.
- Kayma olursa (plandaki sıra): Spark'ta deney 3–4'ü tek koşuya indir (`--sec`), 50K'yı atla (`--sec` ile diğerlerini seç), paralellik 8'i atla.
- Deney koşarken Jupyter'de ağır bir Spark notebook'u açık tutma; CPU paylaşımı ölçümleri bozar. (Şu an 10:55'te başlamış bir Spark JVM'i açık; büyük ihtimalle EDA notebook kernel'i. Deneylerden önce kernel'i kapatmak iyi olur.)
- Her koşunun Flink SQL'i `flink_jobs/_kosu_*.sql` olarak saklanıyor (hangi ayarla koşulduğunun kaydı). Checkpoint'ler `checkpoints/` altında birikiyor; yer kaplarsa deneyler bittikten sonra silinebilir.

### 06 için notlar (Cumartesi iskeleti)
- Gecikme: `alerts.csv` → `latency_ms` yüzdelikleri. Flink'te `alerts_uncommitted.csv` ile karşılaştırıp exactly-once bedelini ayrı göster.
- Doğruluk: alarm `attack_share ≥ 0,5` ise TP. FN için 01'deki pencere tablosuyla birleştir. Alarmlar `(alert_type, src_ip, dst_ip, window_start)` ile eşleşiyor; tekrarlanan turlarda `window_start` farklı olduğu için tur başına ayrı sayılır.
- Throughput: kaynak `numRecordsOut` (Flink) ve `numInputRows` toplamı (Spark) / süre. `hizli_ozet.py` içindeki `is_hizi` fonksiyonu başlangıç noktası olarak kullanılabilir.
- Toparlanma: `meta.json` olayları; kayıp/çift için `temel` ile karşılaştırma (`hizli_ozet.py` bunu yapıyor).

---

## 11. Flink deneylerinden sonra yapılan düzeltmeler (27 Kasım akşamı)

Tam Flink deneyleri koşulduktan sonra iki ölçümün hatalı olduğu görüldü ve düzeltildi. Etkilenen koşular (deney 2'nin tümü, deney 5'in `olum` koşusu) yeniden koşulmalı. Deney 1, 3 ve 4 ile `temel` koşusu geçerli.

### 11.1 Toparlanma süresi yakalanamıyordu (deney 5)
- **Belirti:** `olum` koşusunda job checkpoint'ten dönmüştü, ama `job_bozuldu` ve `job_toparlandi` olayları kaydedilmemişti.
- **Neden:** Yeniden başlatma yalnızca ~1 sn sürüyor. Koşucu REST'i 0,25 sn'de bir yokluyordu, ama JobManager job ayrıntısını ~3 sn önbelleğe aldığı için RESTARTING durumu hiç görünmedi.
- **Düzeltme:** Zamanlar yoklamayla değil, JobManager'ın kendi kaydından okunuyor: `timestamps.RESTARTING` hatanın fark edildiği an, `timestamps.RUNNING` job'ın tekrar çalıştığı an. Ayrıca görevlerin yeniden başlama anları da kaydediliyor.
- **Bulgu (ilk koşudan, REST'ten sonradan okundu):** fark etme 8,8 sn, toparlanma 9,8 sn. Yani yeniden başlatmanın kendisi ~1 sn; sürenin neredeyse tamamı kaybın fark edilmesi (heartbeat zaman aşımı 10 sn).

### 11.2 Throughput süresi ölçülemiyordu (deney 2)
- **Belirti:** Bazı koşularda `is_hizi` 707 milyon kayıt/sn gibi anlamsız değerler çıktı; %25 veride 0 alarm geldi.
- **Neden:**
  - Veri 1–3 sn'de işleniyor, metrikler ise saniyede bir güncelleniyor; süre bu çözünürlükle ölçülemiyordu.
  - Koşucu işlemenin bittiğini görünce job'ı hemen kapatıyordu, son alarmlar commit edilmeden kalıyordu.
- **Düzeltme:**
  - **Flink:** Kaynak sınırlı modda çalışıyor (`scan.bounded.mode = latest-offset`). Job Kafka'daki her şeyi işleyip kendiliğinden bitiyor. Süre, görevlerin ilk başlama anından son bitiş anına kadar JobManager'ın ms çözünürlüklü kaydından okunuyor. Bitişte watermark sonsuza gittiği için bütün pencereler kapanıyor ve alarmlar eksiksiz çıkıyor (%100 veride 109).
  - **Spark:** Karşılığı `availableNow` tetikleyicisi. Süre ilk dolu batch'in başlangıcından son batch'in bitişine kadar ölçülüyor. Son pencereler veri içermeyen son batch'te yazıldığı için o batch de dahil.
  - **Checkpoint 0,2 sn:** Exactly-once job kapanmadan önce son checkpoint'i bekliyor. 5 sn aralıkla bu bekleme süreyi iki katından fazla şişiriyordu (ölçüldü: işleme 2,9 sn, job sonu 7,8 sn). 0,2 sn aralıkla bekleme en fazla 0,2 sn ekliyor. Böylece iki motor da "tüm girdi işlendi ve sonuçlar kalıcı" anına kadar ölçülmüş oluyor.
  - **Dengeli partition'lar (`producer.py --dengeli`):** Kafka istemcisi anahtarsız mesajları toplu (yapışkan) dağıtıyor; 8 partition 130K ile 538K arasında dolmuştu. Ölçekleme deneyinde bu, bir alt görevin diğerinin 4 katı iş yapması demek. Deney 2'de kayıtlar sırayla dağıtılıyor (`seq % 8`). Diğer deneyler eski dağıtımla kalıyor; Flink'te öyle koşuldular ve Spark'ta da aynı olmalı.
- **Doğrulama (deneme):** Flink %100 veride paralellik 1'de 341K, paralellik 4'te 652K kayıt/sn. Spark aynı veride paralellik 1'de 140K, paralellik 4'te 300K kayıt/sn. İki motor da aynı 109 alarmı verdi.

### 11.3 İlk Flink sonuçlarından öne çıkanlar (rapora)
- **Gecikme (d1):** Exactly-once commit beklemesi olmadan saf işleme gecikmesi 1K/sn'de ~15 sn, 50K/sn'de ~0,6 sn. Düşük hızda gecikmenin büyük kısmı watermark beklemesi (dakika çözünürlüğü, Bölüm 8.5). Paralellik 1/2/4 gecikmeyi değiştirmiyor, çünkü bu hızlarda motor doymuyor.
- **Checkpoint (d4):** Saf işleme gecikmesi her aralıkta ~1,6 sn. Commit edilmiş gecikme p50 1,8 / 4,0 / 5,9 sn (aralık 1 / 5 / 10 sn). Exactly-once'ın gecikme bedeli yaklaşık yarım checkpoint aralığı.
- **Backpressure (d3):** Zincirli job azami hızda geride kaldı (yetişme 39,9 sn, p50 23,7 sn). Zincirsiz job yetişti (3,1 sn, p50 4,0 sn).
- **Toparlanma (d5):** Commit edilmiş alarmlar 164 / 164 (temel ile aynı). Commit edilmemişleri de gören tüketici 166 alarm gördü, yani yeniden işlenen 2 alarm.
