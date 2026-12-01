"""
Canlı akış için ML hazırlığı (bir kez çalıştırılır). Offline eğitim → model DOSYALARI → online çıkarım:

  1) Lojistik regresyon (DoS ve PortScan için ayrı) Spark MLlib ile eğitilir ve diske kaydedilir:
       models/dos_lr/, models/portscan_lr/        MLlib PipelineModel  → Spark Streaming PipelineModel.load ile yükler
       models/dos_lr.onnx, models/portscan_lr.onnx  aynı modelin ONNX'i → Flink'teki Java UDF (flink_udf/) ONNX Runtime ile yükler
  2) results/ml_model.json: modelin "kimlik kartı" — karar eşiği (modelin parçası değil, ayar), ön filtre,
     değerlendirme sonuçları ve okunabilirlik için katsayılar.
  3) Doğrulama: eğitim pencerelerinde Spark modeli, ONNX ve katsayı formülü aynı olasılığı vermeli.
  4) Producer'ın okuduğu data/flows_100.parquet ve flows_25.parquet (ham CSV gerekir; --sadece-model ile atlanır).

  python experiments/ml_model_disa_aktar.py [--sadece-model]
Model seçimi ve değerlendirmesi notebooks/03_ml.ipynb'de; burada yalnızca seçilen ayarla son model eğitilir.
"""
import argparse
import json
import math
import os
import shutil
import sys

PROJE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJE, "notebooks"))
from ml_hat import (F, ON_FILTRE, OZELLIKLER, akis_parquet_yaz, canli_model_egit, kat_ata,  # noqa: E402
                    pencere_tablosu, akislari_oku, spark_baslat)

CSV = os.path.join(PROJE, "data", "TrafficLabelling", "*.csv")
PENCERE = os.path.join(PROJE, "data", "ml_pencere.parquet")
MODELLER = os.path.join(PROJE, "models")
DOSYA_ADI = {"DOS": "dos_lr", "PORT_SCAN": "portscan_lr"}


def dogrula(spark_model, onnx_yol, bilgi, w):
    """Aynı pencerelerde üç hesap: Spark PipelineModel.transform, onnxruntime, katsayı formülü (ml_ifade)."""
    import numpy as np
    import onnxruntime as ort
    from pyspark.ml.functions import vector_to_array
    from ml_ifade import logit_sql

    ornek = w.where(F.col("n_akis") >= ON_FILTRE)
    t = (spark_model.transform(ornek)
         .withColumn("p_spark", vector_to_array("probability")[1])
         .withColumn("p_formul", 1 / (1 + F.exp(-F.expr(logit_sql(bilgi)))))
         .select(*OZELLIKLER, "p_spark", "p_formul").toPandas())
    oturum = ort.InferenceSession(onnx_yol, providers=["CPUExecutionProvider"])
    p_onnx = oturum.run(None, {"x": t[OZELLIKLER].to_numpy(np.float64)})[0][:, 0]
    esik = bilgi["esik_olasilik"]
    karar = lambda p: p >= esik
    return {"pencere": len(t),
            "maks_fark_onnx_spark": float(np.max(np.abs(p_onnx - t["p_spark"]))),
            "maks_fark_formul_spark": float(np.max(np.abs(t["p_formul"] - t["p_spark"]))),
            "farkli_karar_onnx": int((karar(p_onnx) != karar(t["p_spark"])).sum()),
            "alarm_spark": int(karar(t["p_spark"]).sum())}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--sadece-model", action="store_true", help="flows_*.parquet'i yeniden yazma (ham CSV gerekmez)")
    a = p.parse_args()

    from ml_onnx import pipeline_onnx
    import onnx

    spark = spark_baslat()
    if not os.path.exists(PENCERE):
        pencere_tablosu(akislari_oku(spark, CSV)).write.mode("overwrite").parquet(PENCERE)
    w = kat_ata(spark.read.parquet(PENCERE)).cache()
    os.makedirs(MODELLER, exist_ok=True)

    kart = {}
    for hedef, ad in [("y_dos", "DOS"), ("y_ps", "PORT_SCAN")]:
        model, bilgi = canli_model_egit(w, hedef)
        mllib_yol = os.path.join(MODELLER, DOSYA_ADI[ad])
        onnx_yol = mllib_yol + ".onnx"
        if os.path.exists(mllib_yol):
            shutil.rmtree(mllib_yol)
        model.write().overwrite().save(mllib_yol)
        onnx.save(pipeline_onnx(model, OZELLIKLER, DOSYA_ADI[ad], bilgi["esik_olasilik"]), onnx_yol)

        bilgi["model_dosyasi"] = {"mllib": os.path.relpath(mllib_yol, PROJE), "onnx": os.path.relpath(onnx_yol, PROJE)}
        bilgi["dogrulama"] = dogrula(model, onnx_yol, bilgi, w)
        kart[ad] = bilgi
        print(f"{ad}: eşik p ≥ {bilgi['esik_olasilik']:.3f} | OOF PR-AUC {bilgi['oof_pr_auc']} | OOF {bilgi['oof']}\n"
              f"     → {bilgi['model_dosyasi']} | doğrulama {bilgi['dogrulama']}", flush=True)
        assert bilgi["dogrulama"]["maks_fark_onnx_spark"] < 1e-9, "ONNX çıktısı Spark modelinden farklı"
        assert math.isclose(bilgi["esik_logit"], math.log(bilgi["esik_olasilik"] / (1 - bilgi["esik_olasilik"])))

    yol = os.path.join(PROJE, "results", "ml_model.json")
    json.dump(kart, open(yol, "w"), indent=1, ensure_ascii=False)
    print("Kaydedildi:", os.path.relpath(yol, PROJE))

    if not a.sadece_model:
        akis_parquet_yaz(spark, CSV, os.path.join(PROJE, "data"))
        for ad in ["flows_100", "flows_25"]:
            d = spark.read.parquet(os.path.join(PROJE, "data", f"{ad}.parquet"))
            print(ad, f"{d.count():,} satır |", ", ".join(d.columns))


if __name__ == "__main__":
    main()
