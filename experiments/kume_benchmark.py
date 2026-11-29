"""
Spark EDA hattının standalone kümede ölçeklenme benchmark'ı.

Aynı hat (notebooks/eda_hat.py) Docker içinde iki şekilde koşulur, ikisi de AYNI Docker CPU'larında:
  kume  : 1 / 2 / 4 worker × 2 çekirdek  → toplam 2 / 4 / 8 çekirdek (yatay ölçekleme, ağ üzerinden shuffle)
  local : master container'ında local[2 / 4 / 8] → tek JVM (dikey ölçekleme, ağ yok)
Her ayar cache'siz (CSV iki kez okunur) ve --onbellek ile, --tekrar kez koşulur.

Önce: Spark streaming deneyleri bitmiş olmalı, Flink container'ları ve Docker'daki ilgisiz
container'lar durdurulmalı (bellek yetmez, CPU ölçümü kirlenir):
  docker compose stop jobmanager taskmanager

  python experiments/kume_benchmark.py                 # tüm matris (~20-25 dk)
  python experiments/kume_benchmark.py --tekrar 1      # hızlı
  python experiments/kume_benchmark.py --sadece kume   # sadece küme koşuları
Sonuç: results/kume_benchmark.json ve ekranda özet tablo.
"""
import argparse
import json
import statistics
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

KOK = Path(__file__).resolve().parent.parent
COMPOSE = ["docker", "compose", "-f", str(KOK / "docker-compose.spark.yml")]
MASTER = "spark://spark-master:7077"
CSV = "/opt/proje/data/TrafficLabelling/*.csv"
CIKTI = KOK / "results" / "kume_benchmark.json"


def kabuk(argv, **kw):
    return subprocess.run(argv, check=True, text=True, **kw)


def canli_worker():
    try:
        with urllib.request.urlopen("http://localhost:8090/json/", timeout=3) as r:
            return int(json.load(r).get("aliveworkers", 0))
    except Exception:
        return -1


def kumeyi_kur(n_worker):
    print(f"\n== küme: {n_worker} worker ==", flush=True)
    kabuk(COMPOSE + ["up", "-d", "--scale", f"spark-worker={n_worker}"], stdout=subprocess.DEVNULL)
    for _ in range(90):
        if canli_worker() == n_worker:
            return
        time.sleep(1)
    sys.exit(f"{n_worker} worker 90 sn içinde kayıt olmadı (şu an: {canli_worker()}). "
             "Bellek yetersiz olabilir: docker stats")


def kos(n_cekirdek, kume, onbellek, kat=1):
    master = MASTER if kume else f"local[{n_cekirdek}]"
    # spark-submit ile driver JVM'i kod çalışmadan açılır: driver belleği koddan değil buradan verilir
    argv = COMPOSE + ["exec", "-T", "spark-master", "/opt/spark/bin/spark-submit", "--master", master,
                      "--driver-memory", "2g" if kume else "4g",
                      "/opt/proje/notebooks/eda_hat.py", "spark", str(n_cekirdek), CSV, "1min"]
    if kume:
        argv += ["--master", MASTER]
    if onbellek:
        argv += ["--onbellek"]
    if kat > 1:
        argv += ["--kat", str(kat)]
    p = subprocess.run(argv, capture_output=True, text=True)
    if p.returncode != 0:
        hata = [s for s in p.stderr.splitlines() if " INFO " not in s and " WARN " not in s]
        sys.exit("Koşu başarısız, spark-submit çıktısının sonu:\n" + "\n".join(hata[-25:]))
    return json.loads(p.stdout.strip().splitlines()[-1])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tekrar", type=int, default=2)
    ap.add_argument("--sadece", choices=["kume", "local"])
    ap.add_argument("--zorla", action="store_true", help="Flink çalışıyor olsa da başla")
    ap.add_argument("--zayif", action="store_true",
                    help="zayıf ölçekleme: veri kaynakla birlikte büyür (1/2/4 worker ↔ 1×/2×/4× veri), sadece cache'li")
    a = ap.parse_args()
    cikti = KOK / "results" / ("kume_zayif.json" if a.zayif else "kume_benchmark.json")

    calisan = kabuk(["docker", "ps", "--format", "{{.Names}}"], capture_output=True).stdout.split()
    flink = [c for c in calisan if "jobmanager" in c or "taskmanager" in c]
    if flink and not a.zorla:
        sys.exit(f"Flink container'ları çalışıyor: {flink}\n"
                 "Önce: docker compose stop jobmanager taskmanager   (ya da --zorla)")
    digerleri = [c for c in calisan if not c.startswith(("proje-", "proje-spark-"))]
    if digerleri:
        print(f"UYARI: ilgisiz container'lar çalışıyor, ölçümü kirletebilir: {', '.join(digerleri)}")

    plan = []   # (tur, worker, çekirdek, veri katı)
    if a.sadece != "local":
        plan += [("kume", w, 2 * w, w if a.zayif else 1) for w in (1, 2, 4)]
    if a.sadece != "kume":
        plan += [("local", 0, n, n // 2 if a.zayif else 1) for n in (2, 4, 8)]
    onbellek_secenek = (True,) if a.zayif else (False, True)

    satirlar = []
    for tur, w, n, kat in plan:
        if tur == "kume":
            kumeyi_kur(w)
        elif canli_worker() != 0:
            print("\n== local: worker'lar kapatılıyor (çekirdekler driver'a kalsın) ==", flush=True)
            kabuk(COMPOSE + ["up", "-d", "--scale", "spark-worker=0"], stdout=subprocess.DEVNULL)
        for onbellek in onbellek_secenek:
            sureler = []
            for t in range(a.tekrar):
                r = kos(n, tur == "kume", onbellek, kat)
                sureler.append(r["sure_sn"])
                print(f"  {tur:5s} {n} çekirdek  veri {kat}×  onbellek={onbellek!s:5s}  tekrar {t + 1}: "
                      f"{r['sure_sn']:6.1f} sn  (girdi partition: {r['girdi_partition']}, "
                      f"pencere: {r['pencere_sayisi']:,})", flush=True)
            satirlar.append({"tur": tur, "worker": w, "cekirdek": n, "kat": kat, "onbellek": onbellek,
                             "sureler": sureler, "medyan_sn": round(statistics.median(sureler), 2),
                             "girdi_partition": r["girdi_partition"], "pencere": r["pencere_sayisi"]})
            cikti.write_text(json.dumps(satirlar, indent=2, ensure_ascii=False))

    # Güçlü ölçekleme: hızlanma = T(taban) / T(n).  Zayıf ölçekleme: verimlilik = T(taban) / T(n), ideal 1,0
    olcu = "zayıf verim" if a.zayif else "hızlanma"
    print(f"\n{'tur':6s} {'çekirdek':>8s} {'veri':>5s} {'önbellek':>9s} {'medyan_sn':>10s} {olcu:>12s}")
    for s in satirlar:
        taban = next(x for x in satirlar if x["tur"] == s["tur"] and x["onbellek"] == s["onbellek"])
        print(f"{s['tur']:6s} {s['cekirdek']:8d} {s['kat']:4d}× {str(s['onbellek']):>9s} {s['medyan_sn']:10.1f} "
              f"{taban['medyan_sn'] / s['medyan_sn']:11.2f}{'' if a.zayif else '×'}")
    print(f"\nKaydedildi: {cikti.relative_to(KOK)}")
    print("Kümeyi kapatmak için: docker compose -f docker-compose.spark.yml down")


if __name__ == "__main__":
    main()
