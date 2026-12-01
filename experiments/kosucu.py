"""
05 – Deney koşucusu

Plandaki 5 deneyi iki motorda, ML tespit hattıyla (lojistik regresyon) otomatik koşturur. Her koşu temiz
topic'lerle başlar ve results/deneyler_ml/<motor>/d<no>/<koşu>/ klasörüne şunları yazar:
  meta.json                    ayarlar, zaman çizelgesi, producer özeti, (toparlanma) olaylar
  producer.csv                 producer'ın saniyelik gerçek hızı
  alerts.csv                   read_committed alarm tüketicisi (gecikme)        ┐ alert_monitor.py
  alerts_uncommitted.csv       (sadece Flink) read_uncommitted tüketici         ┘
  flink_*.csv / kafka_uc.csv   metrik toplayıcı (Flink REST)
  spark_progress.jsonl + spark_metrik.csv   Spark lastProgress

Kullanım
  python experiments/kosucu.py --motor flink --deney 1            # deney 1'in tüm koşuları
  python experiments/kosucu.py --motor spark --deney 1 2 3 4 5
  python experiments/kosucu.py --motor flink --deney 1 --sec hiz1000_p1 hiz5000_p2
  python experiments/kosucu.py --motor flink --deney 4 --hizli    # süreler 1/4 (deneme) → results/deneyler_ml_hizli/
  python experiments/kosucu.py --liste                            # matrisi göster
Model diskten yüklenir: Flink flink_jobs/detect_ml.sql (ONNX + Java UDF), Spark detect_spark.py (MLlib PipelineModel).
  --flink-udf python     : Flink'te Python UDF (Python çıkarımının maliyeti) → results/deneyler_ml_pyudf/
                           (eski "katsayılar SQL'e gömülü" sürümün sonuçları: results/deneyler_ml_formul/)
Biten koşu (meta.json durum=tamam) atlanır; --yeniden ile tekrar koşulur. Yarıda kalan deney
aynı komutla kaldığı yerden devam eder.

Deney matrisi (plan: 3–5 sabit ayarda, paralellik 2, 10K kayıt/sn)
  1 Gecikme          hız 1K/5K/20K/50K × paralellik 1/2/4, ≥90 sn ve ≥150K kayıt, segment "yogun"
  2 Throughput       veri %25/%100 × paralellik 1/2/4/8; veri önce Kafka'ya yüklenir, sonra job
                     açılır ve hepsini işleme süresi ölçülür
  3 Backpressure     hız 5K→10K→20K→50K→100K→200K→azami, her kademe 40 sn, paralellik 2
                     (+ Flink'te zincirleme kapalı ikinci koşu: rampa_p2_zincirsiz)
  4 Checkpoint       aralık 1/5/10 sn (Spark'ta trigger aralığı = her batch bir checkpoint), 120 sn
  5 Toparlanma       10K/sn, 1,8M kayıt; "temel" (hatasız) + "olum" (60. sn'de işçi öldürülür)
                     Flink: işi çalıştıran TaskManager `docker kill`, 30 sn sonra geri başlatılır
                     Spark: sürücü süreci SIGKILL, aynı checkpoint ile hemen yeniden başlatılır
"""
import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ortak  # noqa: E402
from metrik_toplayici import FlinkToplayici, KafkaUcToplayici, spark_duzlestir, spark_satirlari  # noqa: E402
from ortak import PROJE, PY, log, simdi_ms  # noqa: E402

SONUC = os.path.join(PROJE, "results", "deneyler_ml")
FLINK_UDF = {"ad": "java"}        # main() --flink-udf ile değiştirir


# ---------------------------------------------------------------- matris
def matris(hizli=False):
    k = 0.25 if hizli else 1.0
    ort = dict(mod="canli", segment="yogun", paralellik=2, checkpoint_sn=5, trigger_sn=1, veri="100")
    d = {}
    # en az 90 sn ve en az 150K kayıt: 1K/sn'de de yüzdelik hesaplayacak kadar alarm çıksın
    d[1] = [dict(ort, ad=f"hiz{h}_p{p}", hiz=h, sure=max(90, 150_000 / h) * k, paralellik=p)
            for h in [1000, 5000, 20000, 50000] for p in [1, 2, 4]]
    # sinirli: job veriyi bitirince kendiliğinden kapanır, süre motorun ms kaydından okunur
    # checkpoint 0,2 sn: exactly-once job kapanmadan son checkpoint'i bekler, bu bekleme süreye ≤0,2 sn ekler
    # dengeli: partition'lar eşit dolsun (ölçekleme deneyi)
    d[2] = [dict(ort, ad=f"veri{v}_p{p}", mod="onyukle", veri=v, segment="tum", paralellik=p, trigger_sn=0,
                 checkpoint_sn=0.2, sinirli=True, dengeli=True)
            for v in ["25", "100"] for p in [1, 2, 4, 8]]
    rampa = [5000, 10000, 20000, 50000, 100000, 200000]
    kademe = ",".join(f"{h}:{40 * k:g}" for h in rampa + [0])      # son kademe 0 = producer'ın azami hızı
    d[3] = [dict(ort, ad="rampa_p2", kademe=kademe),
            # sadece Flink: zincirleme kapalı → darboğaz ayrı bir görevde kalır, backpressure yayılımı görünür
            dict(ort, ad="rampa_p2_zincirsiz", kademe=kademe, zincir=False, sadece="flink")]
    d[4] = [dict(ort, ad=f"ckpt{c}s", hiz=10000, sure=120 * k, checkpoint_sn=c, trigger_sn=c) for c in [1, 5, 10]]
    adet = int(1_800_000 * k)
    d[5] = [dict(ort, ad="temel", hiz=10000, adet=adet),
            dict(ort, ad="olum", hiz=10000, adet=adet, olum_sn=60 * k, geri_sn=30)]
    return d


# ---------------------------------------------------------------- süreçler
def baslat(argv, cikti=None):
    f = open(cikti, "w") if cikti else subprocess.DEVNULL
    return subprocess.Popen(argv, cwd=PROJE, stdout=f, stderr=subprocess.STDOUT if cikti else subprocess.DEVNULL)


def nazikce_durdur(p, bekle=60):
    if p is None or p.poll() is not None:
        return
    p.send_signal(signal.SIGTERM)
    try:
        p.wait(bekle)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()


def monitor_baslat(topic, cikti, izolasyon="read_committed"):
    return baslat([PY, "alert_monitor.py", "--topic", topic, "--cikti", cikti, "--izolasyon", izolasyon,
                   "--sessiz"], cikti + ".log")


def producer_argv(k, log_yol):
    a = [PY, "producer.py", "--veri", k["veri"], "--segment", k["segment"], "--log", log_yol]
    if k.get("kademe"):
        a += ["--kademe", k["kademe"]]
    else:
        a += ["--hiz", str(k.get("hiz", 0))]
        if k.get("sure"):
            a += ["--sure", str(k["sure"])]
    if k.get("adet"):
        a += ["--adet", str(k["adet"])]
    if k["mod"] == "onyukle":
        a += ["--hiz", "0", "--no-dongu"]
    if k.get("dengeli"):
        a += ["--dengeli"]
    return a


def son_json(yol):
    try:
        for l in reversed(open(yol).read().strip().splitlines()):
            if l.startswith("{"):
                return json.loads(l)
    except (OSError, ValueError):
        pass
    return None


# ---------------------------------------------------------------- Spark kümesi (Docker)
# Streaming deneylerinde Spark, Flink'le aynı kaynağa sahip bir kümede çalışır:
#   Flink: 2 TaskManager × 4 slot × 2,5 GB      Spark: 2 worker × 4 çekirdek × 2,5 GB
# Paralellik p → spark.cores.max = p, executor başına min(p, 4) çekirdek: p ≤ 4 tek worker'da tek executor
# (Flink de p ≤ 4'te slotları tek TaskManager'dan doldurur; hangisi olduğu garanti değil — ölçüm:
# experiments/slot_dagilimi.py → results/flink_slot_dagilimi.json), p = 8 iki worker'da iki executor.
SPARK_DUZEN = {"ad": "kume"}                     # main() --spark ile değiştirir
SPARK_YML = os.path.join(PROJE, "docker-compose.spark.yml")
SPARK_MASTER = "spark://spark-master:7077"
KAP = "/opt/proje"                               # proje klasörünün container içindeki yolu


def kap(yol):
    return yol.replace(PROJE, KAP, 1)


def spark_compose(*a):
    return ["docker", "compose", "-f", SPARK_YML, *a]


def spark_kume_durumu():
    try:
        import urllib.request
        with urllib.request.urlopen("http://localhost:8090/json/", timeout=3) as r:
            return json.load(r)
    except Exception:
        return None


def spark_surucu_sinyal(sinyal):
    """Container'daki driver'a sinyal: TERM yalnızca Python sürecine (sorguyu düzgün kapatır),
    KILL hem Python'a hem SparkSubmit JVM'ine. docker exec sinyalleri içeri iletmediği için /proc taranır."""
    desen = '"python3 "*detect_spark.py*' if sinyal == "TERM" else "*detect_spark.py*"   # boşluk tırnakta: case deseni tek kelime
    betik = ('for p in /proc/[0-9]*; do [ "${p#/proc/}" = "$$" ] && continue; '
             'c=$(tr "\\0" " " < $p/cmdline 2>/dev/null); '
             f'case "$c" in {desen}) kill -{sinyal} ${{p#/proc/}} 2>/dev/null;; esac; done')
    r = subprocess.run(spark_compose("exec", "-T", "spark-master", "sh", "-c", betik), cwd=PROJE,
                       capture_output=True, text=True)
    if r.returncode != 0 and "is not running" not in r.stderr:
        log(f"driver'a {sinyal} gönderilemedi:", r.stderr.strip()[-300:])


def spark_kume_hazirla(bekle=120):
    """Flink'i durdurur (aynı anda koşmasınlar), Spark kümesini 2 worker × 4 çekirdek × 2,5 GB ile açar,
    önceki koşudan kalmış driver varsa öldürür."""
    calisan = ortak.kabuk(["docker", "ps", "--format", "{{.Names}}"], sessiz=True).split()
    if any("jobmanager" in c or "taskmanager" in c for c in calisan):
        log("Flink container'ları durduruluyor (Spark koşarken kaynak paylaşmasınlar)")
        ortak.kabuk(["docker", "compose", "stop", "jobmanager", "taskmanager"], sessiz=True)
    d = spark_kume_durumu()
    hazir = d and d.get("aliveworkers") == 2 and all(w["cores"] == 4 for w in d["workers"] if w["state"] == "ALIVE")
    if not hazir:
        log("Spark kümesi açılıyor: 2 worker × 4 çekirdek × 2,5 GB")
        env = dict(os.environ, SPARK_WORKER_CORES="4", SPARK_WORKER_MEMORY="2560m")
        subprocess.run(spark_compose("up", "-d", "--scale", "spark-worker=2"), cwd=PROJE, env=env,
                       capture_output=True, check=True)
        bas = time.time()
        while time.time() - bas < bekle:
            d = spark_kume_durumu()
            if d and d.get("aliveworkers") == 2 and all(w["cores"] == 4 for w in d["workers"] if w["state"] == "ALIVE"):
                break
            time.sleep(1)
        else:
            raise RuntimeError("Spark kümesi hazır olmadı (2 worker × 4 çekirdek bekleniyordu)")
    spark_surucu_sinyal("KILL")
    bas = time.time()
    while time.time() - bas < 60 and (spark_kume_durumu() or {}).get("activeapps"):
        time.sleep(1)


def spark_durdur(p, bekle=90):
    if p is None or p.poll() is not None:
        return
    if SPARK_DUZEN["ad"] == "kume":
        spark_surucu_sinyal("TERM")
        try:
            p.wait(bekle)
        except subprocess.TimeoutExpired:
            spark_surucu_sinyal("KILL")
            p.wait(30)
    else:
        nazikce_durdur(p, bekle)


# ---------------------------------------------------------------- Spark
def spark_argv(k, klasor, ckpt):
    if SPARK_DUZEN["ad"] == "kume":
        pr = k["paralellik"]
        jars = ",".join(f"{KAP}/jars/{j}" for j in sorted(os.listdir(os.path.join(PROJE, "jars", "spark")))
                        if j.endswith(".jar"))
        return spark_compose(
            "exec", "-T", "spark-master", "/opt/spark/bin/spark-submit", "--master", SPARK_MASTER,
            "--jars", jars, "--driver-memory", "2g",
            "--conf", f"spark.cores.max={pr}", "--conf", f"spark.executor.cores={min(pr, 4)}",
            "--conf", "spark.executor.memory=1500m",
            f"{KAP}/spark_jobs/detect_spark.py", "--master", SPARK_MASTER, "--bootstrap", "kafka:29092",
            "--paralellik", str(pr), "--trigger", str(k["trigger_sn"]), "--checkpoint", kap(ckpt),
            "--metrik", kap(os.path.join(klasor, "spark_progress.jsonl"))) + (
            ["--available-now"] if k.get("sinirli") else [])
    return [PY, os.path.join("spark_jobs", "detect_spark.py"), "--paralellik", str(k["paralellik"]),
            "--trigger", str(k["trigger_sn"]), "--checkpoint", ckpt,
            "--metrik", os.path.join(klasor, "spark_progress.jsonl")] + (
            ["--available-now"] if k.get("sinirli") else [])


def spark_bekle_basladi(jsonl, p, onceki=0, bekle=300):
    """'basladi' olayı ve ilk progress gelene kadar bekler (JVM + paket indirme + ilk batch)."""
    bas = time.time()
    while time.time() - bas < bekle:
        if p.poll() is not None:
            raise RuntimeError("Spark süreci erken çıktı, spark.log'a bak")
        if os.path.exists(jsonl):
            satir = open(jsonl).read().splitlines()[onceki:]
            if any('"olay": "progress"' in s for s in satir):
                return
        time.sleep(0.5)
    raise RuntimeError("Spark zamanında başlamadı")


def spark_islenen(jsonl):
    return sum(s["numInputRows"] or 0 for s in spark_satirlari(jsonl))


# ---------------------------------------------------------------- tek koşu
def kos(motor, deney, k, yeniden=False, kok=SONUC):
    kosu_id = f"ml-{motor}-d{deney}-{k['ad']}".replace("_", "-")
    klasor = os.path.join(kok, motor, f"d{deney}", k["ad"])
    meta_yol = os.path.join(klasor, "meta.json")
    if not yeniden and os.path.exists(meta_yol) and json.load(open(meta_yol)).get("durum") == "tamam":
        log(f"atlandı (bitmiş): {kosu_id}")
        return
    shutil.rmtree(klasor, ignore_errors=True)
    os.makedirs(klasor)
    cikarim = ({"java": "ONNX model dosyası, Java UDF + ONNX Runtime (JVM içinde)",
                "python": "ONNX model dosyası, PyFlink pandas UDF + onnxruntime (ayrı Python süreci)"}[FLINK_UDF["ad"]]
               if motor == "flink" else "MLlib PipelineModel.load + transform")
    meta = {"motor": motor, "deney": deney, "kosu": k["ad"], "tespit": "ml", "cikarim": cikarim,
            "spark_duzen": SPARK_DUZEN["ad"] if motor == "spark" else None, "ayar": k, "durum": "basladi",
            "olaylar": []}

    def olay(ad, **ek):
        meta["olaylar"].append({"t_ms": simdi_ms(), "olay": ad, **ek})
        log(f"[{kosu_id}] {ad}", ek or "")

    def meta_yaz():
        json.dump(meta, open(meta_yol, "w"), indent=2, ensure_ascii=False)

    log(f"=== {kosu_id} ===")
    monitorler, toplayici, spark_p, prod, jid = [], None, None, None, None
    spark_log = os.path.join(klasor, "spark.log")
    jsonl = os.path.join(klasor, "spark_progress.jsonl")
    ckpt_spark = os.path.join(PROJE, "checkpoints", "spark", kosu_id)
    try:
        # 1) temiz başlangıç
        if motor == "flink":
            ortak.flink_kume_hazirla()
            ortak.hepsini_iptal()
        elif SPARK_DUZEN["ad"] == "kume":
            spark_kume_hazirla()
        ortak.topic_sifirla()
        shutil.rmtree(ckpt_spark, ignore_errors=True)
        olay("topic_sifirlandi")

        # 2) throughput deneyi: önce veriyi Kafka'ya yükle
        if k["mod"] == "onyukle":
            p = baslat(producer_argv(k, os.path.join(klasor, "producer.csv")), os.path.join(klasor, "producer.log"))
            p.wait()
            meta["producer"] = son_json(os.path.join(klasor, "producer.log"))
            hedef = meta["producer"]["gonderilen"]
            olay("veri_yuklendi", kayit=hedef)

        # 3) motoru başlat
        if motor == "flink":
            jid = ortak.flink_job_gonder(kosu_id, k["paralellik"], k["checkpoint_sn"], k.get("zincir", True),
                                         k.get("sinirli", False),
                                         sql_dosya=("detect_ml.sql" if FLINK_UDF["ad"] == "java" else "detect_ml_pyudf.sql"))
            meta["jid"] = jid
            olay("job_calisiyor", jid=jid)
            toplayici = FlinkToplayici(jid, klasor)
            toplayici.start()
        else:
            spark_p = baslat(spark_argv(k, klasor, ckpt_spark), spark_log)
            olay("spark_baslatildi", pid=spark_p.pid)
            if k["mod"] == "canli":
                spark_bekle_basladi(jsonl, spark_p)
                olay("spark_calisiyor")
            toplayici = KafkaUcToplayici(klasor)
            toplayici.start()

        alarm_topic = "alerts" if motor == "flink" else "alerts_spark"
        monitorler.append(monitor_baslat(alarm_topic, os.path.join(klasor, "alerts.csv")))
        if motor == "flink":
            monitorler.append(monitor_baslat(alarm_topic, os.path.join(klasor, "alerts_uncommitted.csv"),
                                             "read_uncommitted"))
        time.sleep(1)

        # 4a) throughput: hepsi işlenene kadar bekle
        if k["mod"] == "onyukle":
            # Süre metrik örneklemesinden DEĞİL (1 sn çözünürlük, iş 1–3 sn sürüyor) motorun kendi
            # zaman damgalarından ölçülür:
            #   Flink: sınırlı kaynak → job FINISHED; görevlerin ilk başlama – son bitiş anı (JobManager, ms)
            #   Spark: availableNow → süreç kendiliğinden biter; ilk dolu batch başlangıcı – son dolu batch bitişi
            olay("isleme_basladi")
            bas = time.time()
            while time.time() - bas < 1800:
                if motor == "flink":
                    d = ortak.job_detay(jid)
                    if d["state"] in ("FAILED", "CANCELED"):
                        raise RuntimeError(f"job {d['state']}")
                    if d["state"] == "FINISHED":
                        meta["isleme_sn"] = (max(v["end-time"] for v in d["vertices"])
                                             - min(v["start-time"] for v in d["vertices"])) / 1000
                        break
                elif spark_p.poll() is not None:
                    tum = list(spark_satirlari(jsonl))
                    dolu = [s for s in tum if s["numInputRows"]]
                    if not dolu:
                        raise RuntimeError("Spark veri işlemeden çıktı, spark.log'a bak")
                    bas_ms = min(_iso_ms(s["timestamp"]) for s in dolu)
                    # Bitiş = son batch (veri içermese de): son pencereler watermark ilerleyince, veri içermeyen
                    # bir sonraki batch'te yazılır. Flink'in süresi de son pencerelerin kapanmasını içeriyor.
                    meta["isleme_sn"] = (max(s["wall_ms"] for s in tum) - bas_ms) / 1000
                    meta["spark_islenen"] = sum(s["numInputRows"] for s in dolu)
                    break
                time.sleep(0.2)
            if "isleme_sn" not in meta:
                raise RuntimeError("işleme 30 dk içinde bitmedi")
            meta["is_hizi"] = round(hedef / max(meta["isleme_sn"], 1e-3))
            olay("hepsi_islendi", hedef=hedef, isleme_sn=meta["isleme_sn"], is_hizi=meta["is_hizi"])
            time.sleep(max(10, 2 * k.get("checkpoint_sn", 5)))      # son alarmlar commit edilsin

        # 4b) canlı: producer + (isteğe bağlı) işçi öldürme
        else:
            prod = baslat(producer_argv(k, os.path.join(klasor, "producer.csv")), os.path.join(klasor, "producer.log"))
            olay("producer_basladi")
            if k.get("olum_sn"):
                olum_thread = threading.Thread(target=isci_oldur, daemon=True,
                                               args=(motor, k, jid, spark_p, klasor, ckpt_spark, olay, meta))
                olum_thread.start()
            prod.wait()
            meta["producer"] = son_json(os.path.join(klasor, "producer.log"))
            olay("producer_bitti", **(meta["producer"] or {}))
            if k.get("olum_sn"):
                olum_thread.join(120)
                spark_p = meta.pop("_spark_p", spark_p)
            else:
                # Motor geride kaldıysa (backpressure) Kafka'daki her şeyi işleyene kadar bekle.
                # Producer bitişinden yetişmeye kadar geçen süre ayrı bir backpressure ölçütüdür.
                gonderilen = (meta["producer"] or {}).get("gonderilen", 0)
                bas = time.time()
                while time.time() - bas < 600:
                    if motor == "flink":
                        islenen = toplam_kaynak_cikis(jid, ortak.kaynak_vertex(ortak.job_detay(jid))["id"])
                    else:
                        islenen = spark_islenen(jsonl)
                    if islenen >= gonderilen:
                        break
                    time.sleep(0.5)
                meta["yetisme_sn"] = round(time.time() - bas, 2)
                olay("motor_yetisti", islenen=islenen, gonderilen=gonderilen, sure_sn=meta["yetisme_sn"])
            time.sleep(max(15, 3 * k.get("checkpoint_sn", 5), 3 * k.get("trigger_sn", 1)))   # son alarmlar
        meta["durum"] = "tamam"
    except Exception as e:
        meta["durum"] = "hata"
        meta["hata"] = f"{type(e).__name__}: {e}"
        log("HATA:", meta["hata"])
    finally:
        nazikce_durdur(prod, 5)
        if motor == "flink" and jid:
            try:
                meta["checkpoint_ozet"] = ortak.rest(f"/jobs/{jid}/checkpoints")["counts"]
                meta["flink_job"] = {k2: ortak.job_detay(jid).get(k2) for k2 in ("state", "duration", "start-time")}
            except Exception:
                pass
            ortak.job_iptal(jid)
        if motor == "spark":
            spark_durdur(meta.pop("_spark_p", None) or spark_p, 90)
        if toplayici:
            toplayici.durdur()
        for m in monitorler:
            nazikce_durdur(m, 10)
        if motor == "spark":
            meta["spark_batch"] = spark_duzlestir(jsonl, os.path.join(klasor, "spark_metrik.csv"))
        meta["alarm"] = alarm_say(klasor)
        meta_yaz()
        log(f"=== {kosu_id}: {meta['durum']} | alarm {meta['alarm']} ===")


def _iso_ms(s):
    from datetime import datetime
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)


def toplam_kaynak_cikis(jid, vid):
    for m in ortak.rest(f"/jobs/{jid}/vertices/{vid}/subtasks/metrics"):
        if m["id"].startswith("Source__") and m["id"].endswith(".numRecordsOut"):
            ad = m["id"]
            r = ortak.rest(f"/jobs/{jid}/vertices/{vid}/subtasks/metrics?get={ad}&agg=sum")
            return int(float(r[0]["sum"]))
    return 0


def alarm_say(klasor):
    sonuc = {}
    for ad in ("alerts.csv", "alerts_uncommitted.csv"):
        y = os.path.join(klasor, ad)
        if os.path.exists(y):
            sonuc[ad] = max(0, sum(1 for _ in open(y)) - 1)
    return sonuc


def spark_worker_oldur(k, klasor, olay):
    """Flink'te TaskManager'ı öldürmenin karşılığı: executor'ı çalıştıran worker container'ı docker kill.
    fark etme  = driver'ın executor'ı kayıp (isActive = false) saydığı an
    toparlanma = öldürmeden sonra veri işleyen ilk tamamlanmış mikro-batch
    geri_sn sonra container yeniden başlatılır (Flink'teki gibi)."""
    import urllib.request

    def api(yol):
        with urllib.request.urlopen("http://localhost:4041/api/v1" + yol, timeout=3) as r:
            return json.load(r)

    app = api("/applications")[0]["id"]
    ex = [e for e in api(f"/applications/{app}/executors") if e["id"] != "driver" and e["isActive"]]
    ip_exec = {e["hostPort"].split(":")[0]: e["id"] for e in ex}
    isimler = ortak.kabuk(["docker", "ps", "--format", "{{.Names}}"], sessiz=True).split()
    hedef, hedef_exec = None, None
    for c in sorted(x for x in isimler if "spark-worker" in x):
        ipler = ortak.kabuk(["docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", c],
                            sessiz=True).split()
        for ip in ipler:
            if ip in ip_exec:
                hedef, hedef_exec = c, ip_exec[ip]
                break
        if hedef:
            break
    if not hedef:
        raise RuntimeError(f"executor'ı çalıştıran worker bulunamadı: {ip_exec}")
    ortak.kabuk(["docker", "kill", hedef])
    olay("isci_olduruldu", container=hedef, executor=hedef_exec)
    oldurme_ms, bas = simdi_ms(), time.time()
    jsonl = os.path.join(klasor, "spark_progress.jsonl")
    fark, toparlandi = False, False
    while time.time() - bas < 300 and not toparlandi:
        if not fark:
            try:
                e = next((x for x in api(f"/applications/{app}/allexecutors") if x["id"] == hedef_exec), None)
                if e is not None and not e["isActive"]:
                    olay("job_bozuldu", kaynak="driver", executor=hedef_exec)
                    fark = True
            except Exception:
                pass
        for s in spark_satirlari(jsonl):
            if s.get("wall_ms", 0) > oldurme_ms and (s.get("numInputRows") or 0) > 0:
                olay("job_toparlandi", batch=s.get("batchId"))
                toparlandi = True
                break
        time.sleep(0.25)
    time.sleep(max(0, k.get("geri_sn", 30) - (time.time() - bas)))
    ortak.kabuk(["docker", "start", hedef])
    olay("isci_geri_baslatildi", container=hedef)


def isci_oldur(motor, k, jid, spark_p, klasor, ckpt_spark, olay, meta):
    time.sleep(k["olum_sn"])
    if motor == "flink":
        d = ortak.job_detay(jid)
        agg = next(v for v in d["vertices"] if "WindowAggregate" in v["name"] and not v["name"].startswith("Source"))
        hedef = ortak.vertex_taskmanager_container(jid, agg["id"])
        ortak.kabuk(["docker", "kill", hedef])
        olay("isci_olduruldu", container=hedef)
        # Yeniden başlatma ~1 sn sürüyor; REST'in job durumunu ~3 sn önbelleğe alması yüzünden yoklamayla
        # kaçırılabiliyor. Bu yüzden zamanlar JobManager'ın kendi kaydından okunur:
        #   timestamps.RESTARTING = hatanın fark edildiği an, timestamps.RUNNING = job'ın tekrar çalıştığı an,
        #   görevlerin yeni denemelerinin (attempt ≥ 1) en geç başlama anı = tüm görevler yeniden dağıtıldı
        oldurme_ms, bas = meta["olaylar"][-1]["t_ms"], time.time()
        while time.time() - bas < 90:
            try:
                d = ortak.job_detay(jid)
                ts = d.get("timestamps", {})
                if ts.get("RESTARTING", 0) > oldurme_ms and ts.get("RUNNING", 0) > ts["RESTARTING"] \
                        and ortak.tum_gorevler_calisiyor(d):
                    gorev_bas = max(s.get("start-time", 0) for v in d["vertices"]
                                    for s in ortak.rest(f"/jobs/{jid}/vertices/{v['id']}")["subtasks"])
                    meta["olaylar"].append({"t_ms": ts["RESTARTING"], "olay": "job_bozuldu", "kaynak": "jobmanager"})
                    meta["olaylar"].append({"t_ms": ts["RUNNING"], "olay": "job_toparlandi", "kaynak": "jobmanager",
                                            "gorevler_basladi_ms": gorev_bas})
                    log(f"fark etme {(ts['RESTARTING'] - oldurme_ms) / 1000:.1f} sn, "
                        f"toparlanma {(ts['RUNNING'] - oldurme_ms) / 1000:.1f} sn")
                    break
            except Exception:
                pass
            time.sleep(0.5)
        time.sleep(max(0, k.get("geri_sn", 30) - (time.time() - bas)))
        try:   # REST bu bilgiyi toparlanmadan birkaç sn sonra günceller, o yüzden beklemeden sonra sorulur
            r = ortak.rest(f"/jobs/{jid}/checkpoints")["latest"].get("restored") or {}
            olay("checkpointten_donus", checkpoint_id=r.get("id"), restore_ms=r.get("restore_timestamp"))
        except Exception:
            pass
        ortak.kabuk(["docker", "start", hedef])
        olay("isci_geri_baslatildi", container=hedef)
    elif SPARK_DUZEN["ad"] == "kume":
        spark_worker_oldur(k, klasor, olay)
    else:
        spark_p.kill()                  # SIGKILL: temiz kapanış yok, checkpoint'ten dönülecek
        spark_p.wait()
        olay("isci_olduruldu", pid=spark_p.pid)
        jsonl = os.path.join(klasor, "spark_progress.jsonl")
        onceki = len(open(jsonl).read().splitlines()) if os.path.exists(jsonl) else 0
        yeni = baslat(spark_argv(k, klasor, ckpt_spark), os.path.join(klasor, "spark_yeniden.log"))
        meta["_spark_p"] = yeni
        olay("spark_yeniden_baslatildi", pid=yeni.pid)
        bas = time.time()
        while time.time() - bas < 300 and yeni.poll() is None:
            satir = open(jsonl).read().splitlines()[onceki:]
            veri_var = [json.loads(s) for s in satir if '"olay": "progress"' in s]
            if any((s.get("numInputRows") or 0) > 0 for s in veri_var):
                olay("job_toparlandi")
                break
            time.sleep(0.25)


# ---------------------------------------------------------------- main
def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--motor", choices=["flink", "spark"])
    p.add_argument("--deney", type=int, nargs="+", choices=[1, 2, 3, 4, 5])
    p.add_argument("--sec", nargs="+", help="sadece bu koşu adları")
    p.add_argument("--hizli", action="store_true", help="süreleri 1/4'e indir (deneme)")
    p.add_argument("--yeniden", action="store_true", help="bitmiş koşuları da tekrar koş")
    p.add_argument("--liste", action="store_true")
    p.add_argument("--flink-udf", choices=["java", "python"], default="java",
                   help="Flink'in modeli çalıştırdığı UDF: java (ana hat) ya da python (→ results/deneyler_ml_pyudf/)")
    p.add_argument("--spark", choices=["kume", "yerel"], default="kume",
                   help="kume: Docker'daki Spark kümesi (2 worker × 4 çekirdek); yerel: bu makinede local[n] (eski düzen)")
    a = p.parse_args()
    m = matris(a.hizli)
    if a.liste or not (a.motor and a.deney):
        for no, kosular in m.items():
            print(f"Deney {no}:", ", ".join(x["ad"] for x in kosular))
        return
    FLINK_UDF["ad"] = a.flink_udf
    SPARK_DUZEN["ad"] = a.spark
    if a.motor == "spark" and os.path.exists(os.path.join(PROJE, ".spark_bekle")):
        log("'.spark_bekle' dosyası var: Spark aşaması atlandı (küme düzeni hazırlanıyor)")
        return
    kok = SONUC
    if a.motor == "flink" and a.flink_udf == "python":
        kok += "_pyudf"
    kok = kok + "_hizli" if a.hizli else kok         # deneme koşuları gerçek sonuçlara karışmasın
    os.makedirs(kok, exist_ok=True)
    for no in a.deney:
        for k in m[no]:
            if a.sec and k["ad"] not in a.sec:
                continue
            if k.get("sadece") and k["sadece"] != a.motor:
                continue
            kos(a.motor, no, k, a.yeniden, kok)


if __name__ == "__main__":
    main()
