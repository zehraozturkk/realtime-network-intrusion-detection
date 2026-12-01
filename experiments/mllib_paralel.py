"""
MLlib paralelliğinin kanıtı: canlıda kullanılan lojistik regresyon (ve karşılaştırma için Random Forest)
Spark kümesinde eğitilir; Spark'ın kendi REST API'sinden her task'ın HANGİ EXECUTOR'DA koştuğu kaydedilir.

Üç soruya ölçümle cevap verir:
  1) Veri executor'lara gerçekten dağılıyor mu?   → her partition'ı hangi container işledi, kaç satır
  2) Eğitim veri paralel mi?                       → fit() sırasında açılan job'lar, task'ların executor'lara dağılımı,
                                                      LR'de iterasyon sayısı ≈ "treeAggregate" job sayısı (her iterasyonda
                                                      driver ağırlıkları yollar, executor'lar kendi partition'ında kısmi
                                                      gradyanı hesaplar, driver toplar)
  3) Model paralelliği (ml_hat.ic_cv'deki ThreadPoolExecutor) gerçekten eşzamanlı mı?
                                                   → 4 ayar sırayla vs aynı anda: süreler ve job'ların zaman aralıkları

Kümede çalıştırma (Flink durdurulmuş olmalı, ölçüm kirlenmesin):
  docker compose stop jobmanager taskmanager
  docker compose -f docker-compose.spark.yml up -d --scale spark-worker=2
  python experiments/mllib_paralel.py --docker          # spark-master'da spark-submit ile koşar
Hızlı yerel deneme (küme yok, tek JVM):  python experiments/mllib_paralel.py --master "local[4]" --tekrar 1
Sonuç: results/mllib_paralel.json
"""
import argparse
import json
import os
import socket
import subprocess
import sys
import time
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def docker_ile_kos(arglar):
    """Betiği spark-master container'ında spark-submit ile çalıştırır (kume_benchmark.py ile aynı yol)."""
    compose = ["docker", "compose", "-f", os.path.join(KOK, "docker-compose.spark.yml")]
    hedef = "/opt/proje/results/_mllib_paralel.py"          # results/ container'a yazılabilir bağlı
    subprocess.run(["cp", os.path.abspath(__file__), os.path.join(KOK, "results", "_mllib_paralel.py")], check=True)
    argv = compose + ["exec", "-T", "spark-master", "/opt/spark/bin/spark-submit",
                      "--master", "spark://spark-master:7077", "--driver-memory", "2g", hedef] + arglar
    try:
        sys.exit(subprocess.run(argv).returncode)
    finally:
        os.remove(os.path.join(KOK, "results", "_mllib_paralel.py"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--docker", action="store_true", help="spark-master container'ında spark-submit ile çalıştır")
    ap.add_argument("--partition", default="1,2,4,8")
    ap.add_argument("--tekrar", type=int, default=3)
    ap.add_argument("--master", default=None, help="spark-submit dışında çalışırken, örn. local[4]")
    ap.add_argument("--kok", default=None, help="proje kökü (container'da /opt/proje)")
    a, kalan = ap.parse_known_args()
    if a.docker:
        docker_ile_kos([x for x in sys.argv[1:] if x != "--docker"])

    kok = a.kok or ("/opt/proje" if os.path.exists("/opt/proje/notebooks") else KOK)
    sys.path.insert(0, os.path.join(kok, "notebooks"))
    from pyspark.sql import SparkSession
    from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
    from ml_hat import CANLI_KONFIG, agirlik_ekle, hat, kat_ata, veri_hazirla

    b = SparkSession.builder.appName("mllib-paralellik-kaniti")
    spark = (b.master(a.master) if a.master else b).getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")
    ui, app = sc.uiWebUrl, sc.applicationId

    def rest(yol):
        with urllib.request.urlopen(f"{ui}/api/v1/applications/{app}{yol}", timeout=30) as r:
            return json.load(r)

    def executorlar():
        return {e["id"]: e["hostPort"].split(":")[0] for e in rest("/allexecutors") if e["id"] != "driver"}

    def grup_ozeti(grup):
        """Bir job grubundaki bütün job'lar: adları, zaman aralıkları ve task'ların executor'lara dağılımı."""
        time.sleep(1.5)                                        # REST durumu birkaç yüz ms geriden gelir
        jobs, gorev = [], Counter()
        for jid in sorted(sc.statusTracker().getJobIdsForGroup(grup)):
            j = rest(f"/jobs/{jid}")
            jobs.append({"id": jid, "ad": j["name"], "task": j["numTasks"],
                         "basla": j.get("submissionTime"), "bitis": j.get("completionTime")})
            for sid in j["stageIds"]:
                try:
                    for st in rest(f"/stages/{sid}?details=true"):
                        for t in st.get("tasks", {}).values():
                            gorev[t["executorId"]] += 1
                except Exception:
                    pass                                       # atlanan (skipped) stage'in task listesi yok
        return jobs, dict(gorev)

    ex = executorlar()
    cekirdek = sc.defaultParallelism
    print(f"master: {sc.master} | executor: {len(ex)} {sorted(set(ex.values()))} | toplam çekirdek: {cekirdek}", flush=True)

    w = kat_ata(spark.read.parquet(os.path.join(kok, "data", "ml_pencere.parquet")))
    veri, _ = veri_hazirla(w, "y_dos")
    veri = agirlik_ekle(veri)
    modeller = {
        "LR (canlı model)": lambda: hat("LR", LogisticRegression(regParam=CANLI_KONFIG["regParam"], maxIter=200),
                                         CANLI_KONFIG["agirlikli"]),
        "RF": lambda: hat("RF", RandomForestClassifier(numTrees=100, maxDepth=8, minInstancesPerNode=2, seed=42), True),
    }

    sonuc = {"master": sc.master, "executor": ex, "toplam_cekirdek": cekirdek, "dagilim": [], "egitim": []}

    # ---- 1 + 2: partition sayısına göre veri dağılımı ve eğitim
    for n in [int(x) for x in a.partition.split(",")]:
        d = veri.repartition(n).cache()
        satir = d.count()
        nerede = (d.rdd.mapPartitionsWithIndex(lambda i, it: [(i, socket.gethostname(), sum(1 for _ in it))])
                  .collect())
        sonuc["dagilim"].append({"partition": n, "satir": satir,
                                 "parcalar": [{"parca": i, "container": h, "satir": s} for i, h, s in nerede]})
        print(f"\n== {n} partition, {satir:,} satır | işleyen container'lar: "
              f"{dict(Counter(h for _, h, _ in nerede))}", flush=True)
        for ad, kur in modeller.items():
            sureler, kanit = [], None
            for k in range(a.tekrar):
                grup = f"{ad}-{n}-{k}"
                sc.setJobGroup(grup, grup)
                bas = time.time()
                m = kur().fit(d)
                sureler.append(round(time.time() - bas, 2))
                if k == 0:                                     # kanıt için ilk koşunun job/task kaydı yeterli
                    jobs, gorev = grup_ozeti(grup)
                    kanit = {"job_sayisi": len(jobs), "task_executor": {ex.get(e, e): s for e, s in gorev.items()},
                             "job_adlari": dict(Counter(j["ad"].split(" at ")[0] for j in jobs))}
                    if ad.startswith("LR"):
                        kanit["lr_iterasyon"] = m.stages[-1].summary.totalIterations
                        kanit["treeAggregate_job"] = sum(1 for j in jobs if "treeAggregate" in j["ad"])
            sc.setJobGroup("", "")
            medyan = sorted(sureler)[len(sureler) // 2]
            sonuc["egitim"].append({"model": ad, "partition": n, "sureler": sureler, "medyan_sn": medyan, **kanit})
            print(f"  {ad:18s} medyan {medyan:6.2f} sn | {kanit['job_sayisi']} job | task/executor "
                  f"{kanit['task_executor']}" + (f" | {kanit['lr_iterasyon']} iterasyon, "
                                                 f"{kanit['treeAggregate_job']} treeAggregate job"
                                                 if 'lr_iterasyon' in kanit else ""), flush=True)
        d.unpersist()

    # ---- 3: model paralelliği (ml_hat.ic_cv'deki yol): 4 LR ayarı sırayla ve aynı anda
    d = veri.repartition(cekirdek).cache(); d.count()
    ayarlar = [0.001, 0.01, 0.1, 1.0]

    def egit(c, grup):
        sc.setJobGroup(grup, grup)                             # job grubu iş parçacığına özgü
        hat("LR", LogisticRegression(regParam=c, maxIter=200), True).fit(d)

    bas = time.time()
    for c in ayarlar:
        egit(c, f"sira-{c}")
    sira_sn = time.time() - bas
    bas = time.time()
    with ThreadPoolExecutor(len(ayarlar)) as tp:
        list(tp.map(lambda c: egit(c, f"paralel-{c}"), ayarlar))
    paralel_sn = time.time() - bas
    araliklar = {}
    for c in ayarlar:
        jobs, _ = grup_ozeti(f"paralel-{c}")
        araliklar[str(c)] = [jobs[0]["basla"], jobs[-1]["bitis"]] if jobs else None
    sonuc["model_paralelligi"] = {"ayar_sayisi": len(ayarlar), "sirayla_sn": round(sira_sn, 2),
                                  "ayni_anda_sn": round(paralel_sn, 2), "job_zaman_araliklari": araliklar}
    print(f"\n== model paralelliği: 4 LR ayarı sırayla {sira_sn:.1f} sn, aynı anda {paralel_sn:.1f} sn", flush=True)
    for c, r in araliklar.items():
        print(f"  regParam={c}: {r}")

    # yerel deneme küme sonucunun üzerine yazmasın
    ad = "mllib_paralel.json" if sc.master.startswith("spark://") else "mllib_paralel_yerel.json"
    yol = os.path.join(kok, "results", ad)
    json.dump(sonuc, open(yol, "w"), indent=1, ensure_ascii=False)
    print("\nKaydedildi:", yol)
    spark.stop()


if __name__ == "__main__":
    main()
