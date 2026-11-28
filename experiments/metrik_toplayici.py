"""
05 – Metrik toplayıcı

Flink (REST API, saniyede bir):
  flink_metrik.csv       her vertex için alt görevler üzerinden toplanmış metrikler
                         (numRecordsIn/OutPerSecond, busy/backPressured/idleTimeMsPerSecond;
                          kaynak için işlenen kayıt, pendingRecords = Kafka gerisi, watermarkLag)
  flink_backpressure.csv /backpressure örneklemesi (5 sn'de bir): seviye ve oranlar
  flink_checkpoint.csv   tamamlanan / başarısız her checkpoint: süre, boyut, hizalama
  flink_durum.csv        job durumu (RUNNING / RESTARTING ...) – toparlanma deneyi için 0,25 sn'de bir
Kafka:
  kafka_uc.csv           flows topic'ine yazılmış toplam kayıt (sonu offset toplamı) → gecikme/lag için
Spark:
  spark_progress.jsonl   detect_spark.py'nin yazdığı lastProgress olayları
  spark_metrik.csv       bunun düzleştirilmiş hali (spark_duzlestir)

Tek başına:  python experiments/metrik_toplayici.py flink --cikti results/deneme   (Ctrl-C ile durur)
             python experiments/metrik_toplayici.py spark --girdi x.jsonl --cikti x.csv
"""
import argparse
import csv
import json
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak import KafkaUc, job_detay, log, rest, simdi_ms  # noqa: E402

VERTEX_METRIK = ["numRecordsInPerSecond", "numRecordsOutPerSecond", "busyTimeMsPerSecond",
                 "backPressuredTimeMsPerSecond", "idleTimeMsPerSecond"]
KAYNAK_METRIK_SONEK = ["numRecordsOut", "numRecordsOutPerSecond", "pendingRecords", "watermarkLag"]


class CSVYazici:
    def __init__(self, yol, alanlar):
        self.f = open(yol, "w", newline="")
        self.w = csv.DictWriter(self.f, fieldnames=alanlar, extrasaction="ignore")
        self.w.writeheader()

    def yaz(self, satir):
        self.w.writerow(satir)

    def kapat(self):
        self.f.close()


class FlinkToplayici(threading.Thread):
    def __init__(self, jid, klasor, aralik=1.0, bp_aralik=5.0, durum_aralik=0.25):
        super().__init__(daemon=True)
        self.jid, self.aralik, self.bp_aralik, self.durum_aralik = jid, aralik, bp_aralik, durum_aralik
        self.dur = threading.Event()
        self.m = CSVYazici(os.path.join(klasor, "flink_metrik.csv"),
                           ["t_ms", "vertex", "vertex_adi", "paralellik", "metrik", "sum", "max", "avg", "min"])
        self.bp = CSVYazici(os.path.join(klasor, "flink_backpressure.csv"),
                            ["t_ms", "vertex", "vertex_adi", "seviye", "max_ratio", "ort_ratio",
                             "max_busy", "ort_busy", "max_idle"])
        self.cp = CSVYazici(os.path.join(klasor, "flink_checkpoint.csv"),
                            ["id", "status", "is_savepoint", "trigger_timestamp", "latest_ack_timestamp",
                             "end_to_end_duration", "checkpointed_size", "state_size", "processed_data",
                             "persisted_data", "alignment_buffered", "num_acknowledged_subtasks",
                             "num_subtasks", "failure_message"])
        self.ds = CSVYazici(os.path.join(klasor, "flink_durum.csv"),
                            ["t_ms", "job_durum", "tum_gorevler_calisiyor", "calisan_gorev", "toplam_gorev"])
        self.uc = CSVYazici(os.path.join(klasor, "kafka_uc.csv"), ["t_ms", "kafka_toplam"])
        self.cp_gorulen = set()
        self.kaynak_adlari = {}
        self.son_durum = None
        self.kafka = None

    # -- yardımcılar
    def _kaynak_metrik_adlari(self, vid):
        # Job yeni açıldığında (ya da yeniden başladığında) operatör metrikleri birkaç sn kayıtlı olmayabilir:
        # hepsi bulunana kadar önbelleğe alma
        if len(self.kaynak_adlari.get(vid, [])) < len(KAYNAK_METRIK_SONEK):
            adlar = [m["id"] for m in rest(f"/jobs/{self.jid}/vertices/{vid}/subtasks/metrics")]
            self.kaynak_adlari[vid] = [a for a in adlar if a.startswith("Source__") and a.count(".") == 1
                                       and a.split(".")[1] in KAYNAK_METRIK_SONEK]
        return self.kaynak_adlari[vid]

    def _metrikler(self, t, d):
        for v in d["vertices"]:
            if v["status"] != "RUNNING":
                continue
            adlar = list(VERTEX_METRIK)
            if v["name"].startswith("Source"):
                adlar += self._kaynak_metrik_adlari(v["id"])
            yol = (f"/jobs/{self.jid}/vertices/{v['id']}/subtasks/metrics?get={','.join(adlar)}"
                   f"&agg=sum,max,avg,min")
            for m in rest(yol):
                ad = m["id"].split(".", 1)[1] if m["id"].startswith("Source__") else m["id"]
                self.m.yaz({"t_ms": t, "vertex": v["id"][:8], "vertex_adi": v["name"][:80],
                            "paralellik": v["parallelism"], "metrik": ad, "sum": m.get("sum"),
                            "max": m.get("max"), "avg": m.get("avg"), "min": m.get("min")})

    def _backpressure(self, t, d):
        for v in d["vertices"]:
            if v["status"] != "RUNNING":
                continue
            b = rest(f"/jobs/{self.jid}/vertices/{v['id']}/backpressure")
            alt = b.get("subtasks") or []
            if b.get("status") != "ok" or not alt:
                continue
            r = [s.get("ratio", 0) for s in alt]
            busy = [s.get("busyRatio", 0) for s in alt]
            idle = [s.get("idleRatio", 0) for s in alt]
            self.bp.yaz({"t_ms": t, "vertex": v["id"][:8], "vertex_adi": v["name"][:80],
                         "seviye": b.get("backpressureLevel") or b.get("backpressure-level"),
                         "max_ratio": max(r), "ort_ratio": sum(r) / len(r), "max_busy": max(busy),
                         "ort_busy": sum(busy) / len(busy), "max_idle": max(idle)})

    def _checkpointler(self):
        c = rest(f"/jobs/{self.jid}/checkpoints")
        for h in c.get("history", []):
            if h["status"] == "IN_PROGRESS" or h["id"] in self.cp_gorulen:
                continue
            self.cp_gorulen.add(h["id"])
            self.cp.yaz(h)

    def durum_kaydet(self):
        d = job_detay(self.jid)
        calisan = sum(1 for v in d["vertices"] if v["status"] == "RUNNING")
        tumu = d["state"] == "RUNNING" and calisan == len(d["vertices"])
        anahtar = (d["state"], tumu)
        if anahtar != self.son_durum:          # sadece değişimleri yaz
            self.ds.yaz({"t_ms": simdi_ms(), "job_durum": d["state"], "tum_gorevler_calisiyor": int(tumu),
                         "calisan_gorev": calisan, "toplam_gorev": len(d["vertices"])})
            self.son_durum = anahtar
        return d

    def run(self):
        try:
            self.kafka = KafkaUc()
        except Exception as e:
            log("Kafka uç ölçer açılamadı:", e)
        son_m = son_bp = son_cp = 0.0
        while not self.dur.is_set():
            try:
                simdi = time.time()
                d = self.durum_kaydet()
                if simdi - son_m >= self.aralik:
                    t = simdi_ms()
                    self._metrikler(t, d)
                    if self.kafka:
                        self.uc.yaz({"t_ms": t, "kafka_toplam": self.kafka.toplam()})
                    son_m = simdi
                if simdi - son_bp >= self.bp_aralik:
                    self._backpressure(simdi_ms(), d)
                    son_bp = simdi
                if simdi - son_cp >= 2.0:
                    self._checkpointler()
                    son_cp = simdi
            except Exception as e:     # TaskManager ölümünde REST kısa süre hata verebilir
                log("toplayıcı:", type(e).__name__, str(e)[:120])
            self.dur.wait(self.durum_aralik)
        try:
            self._checkpointler()
        except Exception:
            pass
        for y in (self.m, self.bp, self.cp, self.ds, self.uc):
            y.kapat()
        if self.kafka:
            self.kafka.kapat()

    def durdur(self):
        self.dur.set()
        self.join(30)


class KafkaUcToplayici(threading.Thread):
    """Spark koşularında Kafka'ya yazılan toplam kaydı saniyede bir kaydeder."""

    def __init__(self, klasor):
        super().__init__(daemon=True)
        self.dur = threading.Event()
        self.uc = CSVYazici(os.path.join(klasor, "kafka_uc.csv"), ["t_ms", "kafka_toplam"])

    def run(self):
        k = KafkaUc()
        while not self.dur.is_set():
            try:
                self.uc.yaz({"t_ms": simdi_ms(), "kafka_toplam": k.toplam()})
            except Exception as e:
                log("kafka uç:", e)
            self.dur.wait(1.0)
        k.kapat()
        self.uc.kapat()

    def durdur(self):
        self.dur.set()
        self.join(10)


# ---------------- Spark ----------------
SPARK_ALANLAR = ["wall_ms", "timestamp", "runId", "batchId", "numInputRows", "inputRowsPerSecond",
                 "processedRowsPerSecond", "dur_triggerExecution", "dur_addBatch", "dur_getBatch",
                 "dur_latestOffset", "dur_queryPlanning", "dur_walCommit", "dur_commitOffsets",
                 "offsets_behind_avg", "offsets_behind_max", "offsets_behind_toplam", "state_satir",
                 "state_bellek", "state_guncellenen", "state_gec_atilan", "watermark"]


def spark_satirlari(jsonl):
    if not os.path.exists(jsonl):
        return
    for l in open(jsonl):
        try:
            d = json.loads(l)
        except ValueError:
            continue
        if d.get("olay") != "progress":
            continue
        s = {"wall_ms": d["wall_ms"], "timestamp": d.get("timestamp"), "runId": d.get("runId"),
             "batchId": d.get("batchId"), "numInputRows": d.get("numInputRows"),
             "inputRowsPerSecond": d.get("inputRowsPerSecond"),
             "processedRowsPerSecond": d.get("processedRowsPerSecond"),
             "watermark": (d.get("eventTime") or {}).get("watermark")}
        for k, v in (d.get("durationMs") or {}).items():
            s[f"dur_{k}"] = v
        kaynak = (d.get("sources") or [{}])[0]
        m = kaynak.get("metrics") or {}
        if m:
            s["offsets_behind_avg"] = float(m.get("avgOffsetsBehindLatest", 0))
            s["offsets_behind_max"] = float(m.get("maxOffsetsBehindLatest", 0))
        # Toplam Kafka gerisi: son offset − batch sonu offset (partition'lar üzerinden toplam)
        try:
            son = kaynak.get("latestOffset") or {}
            bit = kaynak.get("endOffset") or {}
            son = json.loads(son) if isinstance(son, str) else son
            bit = json.loads(bit) if isinstance(bit, str) else bit
            s["offsets_behind_toplam"] = sum(int(son[t][p]) - int(bit[t][p]) for t in son for p in son[t])
        except Exception:
            pass
        ops = d.get("stateOperators") or []
        s["state_satir"] = sum(o.get("numRowsTotal", 0) for o in ops)
        s["state_bellek"] = sum(o.get("memoryUsedBytes", 0) for o in ops)
        s["state_guncellenen"] = sum(o.get("numRowsUpdated", 0) for o in ops)
        s["state_gec_atilan"] = sum(o.get("numRowsDroppedByWatermark", 0) for o in ops)
        yield s


def spark_duzlestir(jsonl, csv_yol):
    y = CSVYazici(csv_yol, SPARK_ALANLAR)
    n = 0
    for s in spark_satirlari(jsonl):
        y.yaz(s)
        n += 1
    y.kapat()
    return n


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("motor", choices=["flink", "spark"])
    p.add_argument("--cikti", required=True)
    p.add_argument("--girdi", help="spark: progress jsonl")
    p.add_argument("--jid", help="flink: job id (boş = çalışan ilk job)")
    a = p.parse_args()
    if a.motor == "spark":
        print(spark_duzlestir(a.girdi, a.cikti), "batch yazıldı →", a.cikti)
    else:
        os.makedirs(a.cikti, exist_ok=True)
        jid = a.jid or next(j["jid"] for j in rest("/jobs/overview")["jobs"] if j["state"] == "RUNNING")
        t = FlinkToplayici(jid, a.cikti)
        t.start()
        log("toplanıyor:", jid, "→", a.cikti, "(Ctrl-C ile dur)")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            t.durdur()
