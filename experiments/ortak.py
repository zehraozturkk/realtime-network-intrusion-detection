"""Deney koşucusu ve metrik toplayıcının ortak yardımcıları: Docker, Kafka, Flink REST, job gönderimi."""
import json
import os
import re
import subprocess
import sys
import time
import urllib.request

PROJE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY = sys.executable
FLINK_REST = os.environ.get("FLINK_REST", "http://localhost:8081")
KAFKA = os.environ.get("KAFKA", "localhost:9092")


def simdi_ms():
    return time.time_ns() // 1_000_000


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, file=sys.stderr, flush=True)


def kabuk(cmd, kontrol=True, sessiz=False):
    r = subprocess.run(cmd, cwd=PROJE, shell=isinstance(cmd, str), capture_output=True, text=True)
    if kontrol and r.returncode != 0:
        raise RuntimeError(f"komut başarısız: {cmd}\n{r.stdout}\n{r.stderr}")
    if not sessiz and r.stderr.strip() and r.returncode != 0:
        log(r.stderr.strip()[-500:])
    return r.stdout


def topic_sifirla():
    kabuk(["bash", os.path.join(PROJE, "reset_topics.sh")])


# ---------------- Kafka ----------------
class KafkaUc:
    """flows topic'inin partition sonu offset toplamı (= Kafka'ya yazılmış kayıt sayısı)."""

    def __init__(self, topic="flows"):
        from confluent_kafka import Consumer, TopicPartition
        self.topic = topic
        self.c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"uc-olcer-{time.time_ns()}"})
        md = self.c.list_topics(topic, timeout=10)
        self.tps = [TopicPartition(topic, p) for p in md.topics[topic].partitions]

    def toplam(self):
        return sum(self.c.get_watermark_offsets(tp, timeout=5, cached=False)[1] for tp in self.tps)

    def kapat(self):
        self.c.close()


# ---------------- Flink REST ----------------
def rest(yol, yontem="GET"):
    req = urllib.request.Request(FLINK_REST + yol, method=yontem)
    with urllib.request.urlopen(req, timeout=10) as r:
        govde = r.read()
    return json.loads(govde) if govde else {}


def flink_hazir_mi(slot=8):
    try:
        o = rest("/overview")
        return o["taskmanagers"] >= 2 and o["slots-total"] >= slot
    except Exception:
        return False


def flink_kume_hazirla(bekle=120):
    """İki TaskManager da kayıtlı değilse (ör. toparlanma deneyinden sonra) container'ları başlatır."""
    if flink_hazir_mi():
        return
    log("Flink kümesi eksik, container'lar başlatılıyor...")
    kabuk("docker compose up -d", sessiz=True)
    bas = time.time()
    while time.time() - bas < bekle:
        if flink_hazir_mi():
            return
        time.sleep(2)
    raise RuntimeError("Flink kümesi hazır olmadı (2 TaskManager / 8 slot bekleniyordu)")


def calisan_joblar():
    return [j for j in rest("/jobs/overview")["jobs"] if j["state"] in ("RUNNING", "CREATED", "RESTARTING",
                                                                         "INITIALIZING")]


def job_iptal(jid, bekle=60):
    try:
        rest(f"/jobs/{jid}?mode=cancel", "PATCH")
    except Exception as e:
        log("iptal hatası:", e)
    bas = time.time()
    while time.time() - bas < bekle:
        if rest(f"/jobs/{jid}")["state"] in ("CANCELED", "FAILED", "FINISHED"):
            return
        time.sleep(0.5)


def hepsini_iptal():
    for j in calisan_joblar():
        log("eski job iptal ediliyor:", j["name"], j["jid"])
        job_iptal(j["jid"])


def job_detay(jid):
    return rest(f"/jobs/{jid}")


def tum_gorevler_calisiyor(d):
    return d["state"] == "RUNNING" and all(v["status"] == "RUNNING" for v in d["vertices"])


def flink_job_gonder(kosu_id, paralellik, checkpoint_sn, zincir=True, sinirli=False, bekle=120, sql_dosya="detect_ml.sql"):
    """sql_dosya (detect_ml.sql = Java UDF, detect_ml_pyudf.sql = Python UDF)'nın SET satırlarını bu koşu için değiştirip sql-client ile gönderir, job id döner.
    zincir=False: operatör zincirleme kapatılır (kaynak / JSON çözme / ön-toplama ayrı görevler olur),
    böylece darboğaz bir alt operatördeyse backpressure kaynağa doğru yayıldığı görülebilir.
    sinirli=True: Kafka kaynağı job açıldığı andaki son offset'e kadar okur ve job kendiliğinden biter
    (throughput deneyi: süre JobManager'ın ms çözünürlüklü kaydından okunur, son pencereler de kapanır)."""
    sql = open(os.path.join(PROJE, "flink_jobs", sql_dosya), encoding="utf-8").read()
    degis = {
        "pipeline.name": f"detect-{kosu_id}",
        "parallelism.default": str(paralellik),
        "execution.checkpointing.interval": f"{int(round(checkpoint_sn * 1000))} ms",
        "execution.checkpointing.dir": f"file:///opt/flink/checkpoints/{kosu_id}",
    }
    for anahtar, deger in degis.items():
        sql, n = re.subn(rf"SET '{re.escape(anahtar)}' = '[^']*';", f"SET '{anahtar}' = '{deger}';", sql)
        assert n == 1, anahtar
    if sinirli:
        sql = sql.replace("'scan.startup.mode' = 'earliest-offset',",
                          "'scan.startup.mode' = 'earliest-offset',\n  'scan.bounded.mode' = 'latest-offset',")
    if not zincir:
        sql = sql.replace("SET 'table.local-time-zone'",
                          "SET 'pipeline.operator-chaining.enabled' = 'false';\nSET 'table.local-time-zone'", 1)
    # Her koşuya ayrı transactional-id öneki: önceki job'ların askıda kalan işlemleriyle çakışmasın
    sql = sql.replace("'sink.transactional-id-prefix' = 'detect-alerts'",
                      f"'sink.transactional-id-prefix' = 'detect-{kosu_id}-{int(time.time())}'")
    sql = sql.replace("'properties.group.id' = 'flink-detect'", f"'properties.group.id' = 'flink-{kosu_id}'")
    dosya = f"_kosu_{kosu_id}.sql"
    with open(os.path.join(PROJE, "flink_jobs", dosya), "w", encoding="utf-8") as f:
        f.write(sql)
    cikti = kabuk(["docker", "compose", "exec", "-T", "jobmanager", "./bin/sql-client.sh",
                   "-f", f"/opt/flink/jobs/{dosya}"])
    m = re.search(r"Job ID: ([0-9a-f]{32})", cikti)
    if not m:
        raise RuntimeError("Flink job gönderilemedi:\n" + cikti[-2000:])
    jid = m.group(1)
    bas = time.time()
    while time.time() - bas < bekle:
        d = job_detay(jid)
        if tum_gorevler_calisiyor(d) or d["state"] == "FINISHED":   # sınırlı job çok hızlı bitebilir
            return jid
        if d["state"] in ("FAILED", "CANCELED"):
            raise RuntimeError(f"job {d['state']}")
        time.sleep(0.5)
    raise RuntimeError("job zamanında RUNNING olmadı")


def kaynak_vertex(d):
    return next(v for v in d["vertices"] if v["name"].startswith("Source"))


def vertex_taskmanager_container(jid, vid):
    """Bir vertex'in 0. alt görevini çalıştıran TaskManager'ın container adı (ör. proje-taskmanager-1)."""
    tm = rest(f"/jobs/{jid}/vertices/{vid}/taskmanagers")["taskmanagers"]
    uc = tm[0].get("endpoint") or tm[0].get("host")
    return uc.split(".")[0].split(":")[0]
