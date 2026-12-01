"""
Koşu sonrası hızlı kontrol: her koşu için tek satır özet (asıl analiz 06_sonuclar.ipynb'de).

  python experiments/hizli_ozet.py                 # results/deneyler_ml
  python experiments/hizli_ozet.py --kok results/deneyler_ml_pyudf

Sütunlar
  alarm / alarm_unc   read_committed / read_uncommitted alarm sayısı (unc sadece Flink)
  p50/p95/p99         read_committed gecikme (ms) = alarm anı − penceredeki son kaydın ingest_ms'i
  unc_p50             Flink: commit beklemesi olmadan saf işleme gecikmesi
  is_hizi             d2: işlenen kayıt / (son − ilk işleme anı)  kayıt/sn
  yetisme_sn          producer bittikten sonra motorun Kafka'yı bitirmesi için geçen süre
  toparlanma_sn       d5/olum: işçinin öldürülmesinden job'ın tekrar çalışmasına kadar
  cift / kayip        d5/olum: aynı ayarlı "temel" koşuya göre fazla / eksik alarm (pencere anahtarıyla)
"""
import argparse
import glob
import json
import os

import pandas as pd

PROJE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ANAHTAR = ["alert_type", "src_ip", "dst_ip", "window_start"]


def oku(yol):
    try:
        d = pd.read_csv(yol)
        return d if len(d) else None
    except (OSError, pd.errors.EmptyDataError):
        return None


def is_hizi(klasor, motor, meta):
    if motor == "flink":
        m = oku(os.path.join(klasor, "flink_metrik.csv"))
        if m is None:
            return None
        s = m[(m.metrik == "numRecordsOut") & m.vertex_adi.str.startswith("Source")].sort_values("t_ms")
        s = s[s["sum"] > 0]
        if len(s) < 2:
            return None
        bitis = s[s["sum"] >= s["sum"].max()].t_ms.min()
        return s["sum"].max() / max((bitis - s.t_ms.min()) / 1000, 1e-3)
    m = oku(os.path.join(klasor, "spark_metrik.csv"))
    if m is None:
        return None
    m = m[m.numInputRows > 0]
    if not len(m):
        return None
    bas = pd.to_datetime(m.timestamp.iloc[0]).value // 1_000_000     # ilk dolu batch'in başlangıcı
    return m.numInputRows.sum() / max((m.wall_ms.iloc[-1] - bas) / 1000, 1e-3)


def satir(klasor):
    meta = json.load(open(os.path.join(klasor, "meta.json")))
    motor, r = meta["motor"], {"motor": meta["motor"], "deney": meta["deney"], "kosu": meta["kosu"],
                               "durum": meta["durum"]}
    a = oku(os.path.join(klasor, "alerts.csv"))
    r["alarm"] = 0 if a is None else len(a)
    if a is not None:
        q = a.latency_ms.quantile([0.5, 0.95, 0.99])
        r.update(p50=q[0.5], p95=q[0.95], p99=q[0.99])
    u = oku(os.path.join(klasor, "alerts_uncommitted.csv"))
    if u is not None:
        r["alarm_unc"] = len(u)
        r["unc_p50"] = u.latency_ms.median()
    if meta["deney"] == 2:
        r["is_hizi"] = meta.get("is_hizi") or is_hizi(klasor, motor, meta)
        r["isleme_sn"] = meta.get("isleme_sn")
    r["yetisme_sn"] = meta.get("yetisme_sn")
    olay = {o["olay"]: o["t_ms"] for o in meta.get("olaylar", [])}
    if "isci_olduruldu" in olay and "job_bozuldu" in olay:
        r["fark_etme_sn"] = (olay["job_bozuldu"] - olay["isci_olduruldu"]) / 1000
    if "isci_olduruldu" in olay and "job_toparlandi" in olay:
        r["toparlanma_sn"] = (olay["job_toparlandi"] - olay["isci_olduruldu"]) / 1000
        temel = oku(os.path.join(os.path.dirname(klasor), "temel", "alerts.csv"))
        if temel is not None and a is not None:
            t = temel[ANAHTAR].fillna("").value_counts()
            o = a[ANAHTAR].fillna("").value_counts()
            fark = o.subtract(t, fill_value=0)
            r["cift"] = int(fark[fark > 0].sum())
            r["kayip"] = int(-fark[fark < 0].sum())
    return r


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--kok", default=os.path.join(PROJE, "results", "deneyler_ml"))
    a = p.parse_args()
    satirlar = [satir(os.path.dirname(m)) for m in sorted(glob.glob(os.path.join(a.kok, "*", "d*", "*", "meta.json")))]
    if not satirlar:
        print("koşu bulunamadı:", a.kok)
        return
    d = pd.DataFrame(satirlar).sort_values(["deney", "kosu", "motor"])
    pd.set_option("display.width", 200)
    print(d.round(1).to_string(index=False))


if __name__ == "__main__":
    main()
