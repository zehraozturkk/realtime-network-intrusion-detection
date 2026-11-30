"""
Canlı akış için ML hazırlığı (bir kez çalıştırılır):
  1) Lojistik regresyon (DoS ve PortScan için ayrı) → results/ml_model.json
     Katsayılar, ölçekleme parametreleri ve karar eşiği; Flink SQL ve Spark job'u bu dosyadan ifade üretir.
  2) Producer'ın okuduğu data/flows_100.parquet ve flows_25.parquet → akış süresi, bayt, paket, bayrak kolonlarıyla.

  python experiments/ml_model_disa_aktar.py
Model seçimi ve değerlendirmesi notebooks/03_ml.ipynb'de; burada yalnızca seçilen ayarla son model eğitilir.
"""
import json
import os
import sys

PROJE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJE, "notebooks"))
from ml_hat import (F, akis_parquet_yaz, canli_model_egit, kat_ata, pencere_tablosu,  # noqa: E402
                    akislari_oku, spark_baslat)

CSV = os.path.join(PROJE, "data", "TrafficLabelling", "*.csv")
PENCERE = os.path.join(PROJE, "data", "ml_pencere.parquet")


def main():
    spark = spark_baslat()
    if not os.path.exists(PENCERE):
        pencere_tablosu(akislari_oku(spark, CSV)).write.mode("overwrite").parquet(PENCERE)
    w = kat_ata(spark.read.parquet(PENCERE)).cache()

    modeller = {}
    for hedef, ad in [("y_dos", "DOS"), ("y_ps", "PORT_SCAN")]:
        m = canli_model_egit(w, hedef)
        modeller[ad] = m
        print(f"{ad}: eşik p ≥ {m['esik_olasilik']:.3f} | OOF PR-AUC {m['oof_pr_auc']} | OOF {m['oof']} | "
              f"türler {m['oof_turler']}", flush=True)
    yol = os.path.join(PROJE, "results", "ml_model.json")
    json.dump(modeller, open(yol, "w"), indent=1, ensure_ascii=False)
    print("Kaydedildi:", os.path.relpath(yol, PROJE))

    akis_parquet_yaz(spark, CSV, os.path.join(PROJE, "data"))
    for ad in ["flows_100", "flows_25"]:
        d = spark.read.parquet(os.path.join(PROJE, "data", f"{ad}.parquet"))
        print(ad, f"{d.count():,} satır |", ", ".join(d.columns))


if __name__ == "__main__":
    main()
