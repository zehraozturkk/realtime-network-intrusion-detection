"""
03_ml.ipynb'nin yardımcıları: pencere özellik tablosu, sızıntısız bölme, model eğitimi ve değerlendirme.
Tüm hesap Spark'ta (MLlib); sürücüye yalnızca küçük özet tablolar gelir.
"""
import math
import os
import sys

from pyspark.sql import SparkSession, Window, functions as F

SALDIRGAN = "172.16.0.1"           # CIC-IDS2017'de PortScan ve DoS/DDoS'un tek kaynağı (notebook 01, hücre 15)
MIN_AKIS = 10                      # pencere etiketi için en az bu kadar saldırı akışı (01 ile aynı tanım)
BLOK_DK = 10                       # bölme birimi: 10 dakikalık zaman bloğu
EMBARGO_DK = 2                     # test bloğuna bu kadar yakın train pencereleri atılır

# Davranış özellikleri. Kimlik (IP, port numarası), zaman (saat) ve işletim sistemi parmak izi
# (Init_Win_bytes, header uzunlukları, TTL benzeri) BİLEREK yok: bunlar saldırganı tanır, saldırıyı değil.
OZELLIKLER = [
    "n_akis", "farkli_port", "farkli_hedef", "hedef_baglanti", "farkli_kaynak_port",
    "syn_orani", "rst_orani", "fin_orani", "cevapsiz_orani", "kucuk_akis_orani",
    "ort_sure_sn", "maks_sure_sn", "ort_iat_sn",
    "ort_fwd_paket", "ort_bwd_paket", "ort_fwd_bayt", "ort_bwd_bayt", "ort_paket_boyu",
]


def spark_baslat(n="*", bellek="6g"):
    if "JAVA_HOME" not in os.environ:
        for aday in [os.path.join(sys.prefix, "lib", "jvm"), sys.prefix]:
            if os.path.exists(os.path.join(aday, "bin", "java")):
                os.environ["JAVA_HOME"] = aday
                break
    s = (SparkSession.builder.master(f"local[{n}]").appName("CICIDS2017-ML")
         .config("spark.driver.memory", bellek)
         .config("spark.sql.shuffle.partitions", "16")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    return s


def _sayi(ad, tip="double"):
    return F.expr(f"try_cast(`{ad}` as {tip})")


def akislari_oku(spark, csv_glob):
    """CSV → temiz akış tablosu. Temizlik 01 ile aynı: bozuk Flow Bytes/s / Packets/s, boş port/IP atılır,
    iki zaman biçimi ve 12 saat düzeltmesi."""
    raw = spark.read.option("header", True).option("encoding", "ISO-8859-1").csv(csv_glob) \
               .select("*", F.col("_metadata.file_name").alias("dosya_adi"))
    raw = raw.toDF(*[c.strip() for c in raw.columns])
    a = raw.select(
        F.regexp_extract("dosya_adi", r"^(.*?)\.pcap", 1).alias("dosya"),
        F.col("Source IP").alias("src_ip"), F.col("Destination IP").alias("dst_ip"),
        _sayi("Source Port", "int").alias("src_port"), _sayi("Destination Port", "int").alias("dst_port"),
        _sayi("Protocol", "int").alias("protocol"),
        F.trim("Timestamp").alias("timestamp_raw"),
        _sayi("Flow Bytes/s").alias("fb"), _sayi("Flow Packets/s").alias("fp"),
        (_sayi("Flow Duration") / 1e6).alias("sure_sn"),
        (_sayi("Flow IAT Mean") / 1e6).alias("iat_sn"),
        _sayi("Total Fwd Packets").alias("fwd_paket"), _sayi("Total Backward Packets").alias("bwd_paket"),
        _sayi("Total Length of Fwd Packets").alias("fwd_bayt"), _sayi("Total Length of Bwd Packets").alias("bwd_bayt"),
        _sayi("Average Packet Size").alias("paket_boyu"),
        _sayi("SYN Flag Count", "int").alias("syn"), _sayi("RST Flag Count", "int").alias("rst"),
        _sayi("FIN Flag Count", "int").alias("fin"),
        F.trim("Label").alias("label"),
    ).where(F.col("label").isNotNull() & (F.col("label") != ""))
    for c in ["fb", "fp"]:
        a = a.where(F.col(c).isNotNull() & ~F.isnan(c) & (F.abs(F.col(c)) != float("inf")))
    a = a.where(F.col("dst_port").isNotNull() & F.col("src_ip").isNotNull())
    ts = F.coalesce(F.expr("try_to_timestamp(timestamp_raw, 'd/M/yyyy H:mm:ss')"),
                    F.expr("try_to_timestamp(timestamp_raw, 'd/M/yyyy H:mm')"))
    a = a.withColumn("ts", ts).where(F.col("ts").isNotNull())
    a = a.withColumn("ts", F.when(F.hour("ts") < 8, F.col("ts") + F.expr("INTERVAL 12 HOURS")).otherwise(F.col("ts")))
    return a.withColumn("pencere", F.window("ts", "1 minute").start)


def pencere_tablosu(a):
    """(src_ip, dakika) başına özellikler + etiket. Özelliklerin hepsi Flink SQL'de pencere sorgusuyla hesaplanabilir."""
    a = (a.withColumn("is_ps", (F.col("label") == "PortScan").cast("int"))
          .withColumn("is_dos", F.lower("label").contains("dos").cast("int")))
    w = a.groupBy("src_ip", "pencere").agg(
        F.count("*").alias("n_akis"),
        F.countDistinct(F.when(F.col("dst_port") < 32768, F.col("dst_port"))).alias("farkli_port"),
        F.countDistinct("dst_ip").alias("farkli_hedef"),
        F.countDistinct("src_port").alias("farkli_kaynak_port"),
        F.avg((F.col("syn") > 0).cast("double")).alias("syn_orani"),
        F.avg((F.col("rst") > 0).cast("double")).alias("rst_orani"),
        F.avg((F.col("fin") > 0).cast("double")).alias("fin_orani"),
        F.avg((F.col("bwd_paket") == 0).cast("double")).alias("cevapsiz_orani"),
        F.avg(((F.col("fwd_paket") + F.col("bwd_paket")) <= 3).cast("double")).alias("kucuk_akis_orani"),
        F.avg("sure_sn").alias("ort_sure_sn"), F.max("sure_sn").alias("maks_sure_sn"),
        F.avg("iat_sn").alias("ort_iat_sn"),
        F.avg("fwd_paket").alias("ort_fwd_paket"), F.avg("bwd_paket").alias("ort_bwd_paket"),
        F.avg("fwd_bayt").alias("ort_fwd_bayt"), F.avg("bwd_bayt").alias("ort_bwd_bayt"),
        F.avg("paket_boyu").alias("ort_paket_boyu"),
        # --- etiket alanları: ÖZELLİK DEĞİL ---
        F.avg("is_ps").alias("ps_payi"), F.sum("is_ps").alias("ps_akis"),
        F.avg("is_dos").alias("dos_payi"), F.sum("is_dos").alias("dos_akis"),
        F.max(F.when(F.col("label") != "BENIGN", F.col("label"))).alias("saldiri_turu"),
        F.first("dosya").alias("dosya"))
    hedef = (a.groupBy("src_ip", "pencere", "dst_ip").count()
              .groupBy("src_ip", "pencere").agg(F.max("count").alias("hedef_baglanti")))
    w = w.join(hedef, ["src_ip", "pencere"])
    saldirgan = F.col("src_ip") == SALDIRGAN
    w = (w.withColumn("y_ps", (saldirgan & (F.col("ps_payi") >= 0.5) & (F.col("ps_akis") >= MIN_AKIS)).cast("int"))
          .withColumn("y_dos", (saldirgan & (F.col("dos_payi") >= 0.5) & (F.col("dos_akis") >= MIN_AKIS)).cast("int"))
          # belirsiz: saldırı akışı var ama etiket tanımını karşılamıyor (az akış ya da pay < %50) → doğruluğu bilinmiyor
          .withColumn("belirsiz", (((F.col("ps_akis") + F.col("dos_akis")) > 0)
                                   & (F.col("y_ps") + F.col("y_dos") == 0)).cast("int"))
          # 01'deki bilinen etiket hatası: Perşembe Infiltration'da 192.168.10.8 iç ağı tarıyor ama BENIGN etiketli
          .withColumn("etiketsiz_tarama", ((F.col("src_ip") == "192.168.10.8")
                                           & F.col("dosya").contains("Infilteration")).cast("int"))
          .withColumn("dakika", (F.unix_timestamp("pencere") / 60).cast("long"))
          .withColumn("blok", F.floor(F.col("dakika") / BLOK_DK).cast("long")))
    return w


def kat_ata(w, k=5):
    """Zaman bloklarını k kata dağıtır. Saldırı içeren bloklar her saldırı türü için zaman sırasıyla
    katlara sırayla dağıtılır (her türün blokları katlara yayılsın); geri kalan bloklar hash ile."""
    tur_blok = (w.where((F.col("y_ps") == 1) | (F.col("y_dos") == 1))
                 .groupBy("blok").agg(F.first("saldiri_turu").alias("tur")))
    sira = Window.partitionBy("tur").orderBy("blok")
    tur_blok = tur_blok.withColumn("kat_s", (F.row_number().over(sira) - 1 + F.abs(F.hash("tur"))) % k)
    bloklar = (w.select("blok").distinct().join(tur_blok.select("blok", "kat_s"), "blok", "left")
                .withColumn("kat", F.coalesce("kat_s", F.abs(F.hash("blok", F.lit(7))) % k).cast("int"))
                .select("blok", "kat"))
    return w.join(F.broadcast(bloklar), "blok")


def bol(w, test_katlari):
    """Test = verilen katlar. Train = geri kalan katlar, AMA test bloğuna EMBARGO_DK dakikadan yakın
    pencereler hariç (blok sınırındaki ardışık dakikalar iki tarafa düşmesin)."""
    test_k = F.col("kat").isin(list(test_katlari))
    bloklar = w.select("blok", "kat").distinct().where(test_k).select(F.col("blok").alias("tb"))
    tb = [r.tb for r in bloklar.collect()]
    once = F.floor((F.col("dakika") - EMBARGO_DK) / BLOK_DK)
    sonra = F.floor((F.col("dakika") + EMBARGO_DK) / BLOK_DK)
    yakin = once.isin(tb) | sonra.isin(tb)
    return w.where(~test_k & ~yakin), w.where(test_k)


# ----------------------------------------------------------------------------------------------
# Modeller ve değerlendirme
# ----------------------------------------------------------------------------------------------
from concurrent.futures import ThreadPoolExecutor

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import SQLTransformer, StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array

MIN_PRECISION = 0.9      # kuralın eşiği de bu ölçütle seçildi (01): precision ≥ %90 olanlar içinde en yüksek recall
ON_FILTRE = 10           # < 10 akışlı pencere etiket tanımı gereği saldırı olamaz → modele hiç gitmez, "normal" sayılır


def izgara():
    """(ad, aile, kurucu) listesi. Ağaç modelleri ham özellikle, lojistik regresyon log1p + ölçekleme ile."""
    g = []
    for c in [0.001, 0.01, 0.1]:
        g.append((f"LR C={c}", "LR", lambda c=c: LogisticRegression(regParam=c, maxIter=200)))
    for d in [4, 8, 12]:
        g.append((f"RF derinlik={d}", "RF", lambda d=d: RandomForestClassifier(numTrees=100, maxDepth=d,
                                                                               minInstancesPerNode=2, seed=42)))
    for d in [2, 3, 5]:
        g.append((f"GBT derinlik={d}", "GBT", lambda d=d: GBTClassifier(maxIter=40, maxDepth=d, stepSize=0.1, seed=42)))
    return g


def hat(aile, siniflandirici, agirlikli):
    if agirlikli:
        siniflandirici.setWeightCol("agirlik")
    siniflandirici.setFeaturesCol("x").setLabelCol("y")
    if aile == "LR":
        log = ", ".join(f"log1p({c}) AS l_{c}" for c in OZELLIKLER)
        return Pipeline(stages=[SQLTransformer(statement=f"SELECT *, {log} FROM __THIS__"),
                                VectorAssembler(inputCols=[f"l_{c}" for c in OZELLIKLER], outputCol="x_ham"),
                                StandardScaler(inputCol="x_ham", outputCol="x", withMean=True),
                                siniflandirici])
    return Pipeline(stages=[VectorAssembler(inputCols=OZELLIKLER, outputCol="x"), siniflandirici])


def agirlik_ekle(train):
    """Karekök-dengeli ağırlık: pozitif örnek √(negatif/pozitif) kat sayılır. Tam dengeli ağırlık (01'deki gibi
    ~5000×) modeli her şüpheliye alarm vermeye iter; karekök bunu yumuşatır. Oran SADECE train'den hesaplanır."""
    r = train.agg(F.sum("y").alias("p"), F.count("*").alias("n")).first()
    k = math.sqrt((r.n - r.p) / max(r.p, 1))
    return train.withColumn("agirlik", F.when(F.col("y") == 1, F.lit(k)).otherwise(F.lit(1.0)))


def olasilik(model, df):
    return model.transform(df).withColumn("p", vector_to_array("probability")[1])


def pr_auc(tahmin):
    """Precision-recall eğrisinin altındaki alan: eşikten bağımsız, dengesiz veride ROC-AUC'tan daha dürüst."""
    ev = BinaryClassificationEvaluator(labelCol="y", rawPredictionCol="p", metricName="areaUnderPR")
    return ev.evaluate(tahmin.select(F.col("p").cast("double"), F.col("y").cast("double")))


def esik_sec(tahmin, skor="p"):
    """Skoru büyükten küçüğe sırala, her olası eşikte kümülatif TP/FP. Precision ≥ MIN_PRECISION olanlardan
    recall'u en yüksek (eşitlikte en yüksek eşik) seçilir; hiçbiri yoksa F1'i en yüksek olan."""
    toplam_p = tahmin.agg(F.sum("y")).first()[0] or 0
    w = Window.orderBy(F.desc(skor)).rowsBetween(Window.unboundedPreceding, 0)
    e = (tahmin.groupBy(skor).agg(F.sum("y").alias("tp_e"), F.count("*").alias("n_e"))
               .withColumn("tp", F.sum("tp_e").over(w)).withColumn("n", F.sum("n_e").over(w))
               .withColumn("precision", F.col("tp") / F.col("n"))
               .withColumn("recall", F.col("tp") / F.lit(max(toplam_p, 1)))
               .withColumn("f1", 2 * F.col("precision") * F.col("recall")
                           / F.greatest(F.col("precision") + F.col("recall"), F.lit(1e-9))))
    uygun = e.where(F.col("precision") >= MIN_PRECISION).orderBy(F.desc("recall"), F.desc(skor)).first()
    sec = uygun or e.orderBy(F.desc("f1"), F.desc(skor)).first()
    return float(sec[skor])


def sayim(tahmin, esik, skor="p"):
    t = F.col(skor) >= esik
    r = tahmin.agg(F.sum((t & (F.col("y") == 1)).cast("int")).alias("tp"),
                   F.sum((t & (F.col("y") == 0)).cast("int")).alias("fp"),
                   F.sum((~t & (F.col("y") == 1)).cast("int")).alias("fn")).first()
    tp, fp, fn = r.tp or 0, r.fp or 0, r.fn or 0
    return {"tp": tp, "fp": fp, "fn": fn,
            "precision": round(tp / max(tp + fp, 1), 3), "recall": round(tp / max(tp + fn, 1), 3)}


def veri_hazirla(w, hedef):
    """hedef: 'y_ps' ya da 'y_dos'. Belirsiz etiketli ve bilinen etiket hatalı pencereler atılır; ön filtre uygulanır."""
    temiz = w.where("belirsiz = 0 AND etiketsiz_tarama = 0").withColumn("y", F.col(hedef).cast("double"))
    return temiz.where(F.col("n_akis") >= ON_FILTRE), temiz.where(F.col("n_akis") < ON_FILTRE)


def ic_cv(train, konfigler, ic_katlar, paralel=4):
    """Train'in kendi katlarıyla (yine embargolu) iç CV. Her konfig için: katlar dışı (OOF) tahminler,
    OOF PR-AUC ve aşırı öğrenmeyi görmek için train PR-AUC ortalaması. Konfigler iş parçacıklarıyla PARALEL
    eğitilir (Spark aynı anda birden çok job çalıştırabilir; MLlib CrossValidator'ın parallelism ayarı da budur)."""
    bolmeler = []
    for k in ic_katlar:
        i_tr, i_va = bol(train, [k])
        bolmeler.append((agirlik_ekle(i_tr).cache(), i_va.cache()))

    def bir_konfig(kf):
        ad, aile, kur, agirlikli = kf
        oof, tr_auc = None, []
        for i_tr, i_va in bolmeler:
            m = hat(aile, kur(), agirlikli).fit(i_tr)
            tr_auc.append(pr_auc(olasilik(m, i_tr)))
            t = olasilik(m, i_va).select("src_ip", "pencere", "y", "p", "saldiri_turu")
            oof = t if oof is None else oof.unionByName(t)
        oof = oof.cache()
        return {"ad": ad, "aile": aile, "agirlikli": agirlikli, "kur": kur,
                "train_pr_auc": round(sum(tr_auc) / len(tr_auc), 4), "oof_pr_auc": round(pr_auc(oof), 4), "oof": oof}

    with ThreadPoolExecutor(paralel) as ex:
        sonuc = list(ex.map(bir_konfig, konfigler))
    for i_tr, i_va in bolmeler:
        i_tr.unpersist(); i_va.unpersist()
    return sonuc


KURAL_SKORU = {"y_ps": "farkli_port", "y_dos": "hedef_baglanti"}   # 01'deki eşik kuralının kullandığı tek özellik


def dis_kat(w, hedef, test_kat, konfigler, k=5, paralel=5):
    """Bir dış kat: test_kat test, gerisi train (embargolu). Train içinde iç CV ile her aile için en iyi konfig
    ve karar eşiği seçilir, model tüm train'le yeniden eğitilir, test BİR KEZ değerlendirilir.
    Kural da aynı yoldan geçer: eşiği yalnızca train'de seçilir."""
    veri, filtre_disi = veri_hazirla(w, hedef)
    train, test = bol(veri, [test_kat])
    train, test = train.cache(), test.cache()
    # ön filtreye takılan test pencerelerinde pozitif olmamalı (etiket tanımı gereği); kontrol:
    kacan = filtre_disi.where((F.col("kat") == test_kat) & (F.col("y") == 1)).count()
    ic_katlar = [x for x in range(k) if x != test_kat]
    ic = ic_cv(train, konfigler, ic_katlar, paralel)

    sonuc = {"hedef": hedef, "test_kat": test_kat, "filtreden_kacan_pozitif": kacan,
             "train_n": train.count(), "train_poz": int(train.agg(F.sum("y")).first()[0] or 0),
             "test_n": test.count(), "test_poz": int(test.agg(F.sum("y")).first()[0] or 0),
             "izgara": [{x: r[x] for x in ("ad", "agirlikli", "train_pr_auc", "oof_pr_auc")} for r in ic],
             "modeller": []}
    tahminler = {}

    # --- kural: skor = tek özellik, eşik train'de ---
    s = KURAL_SKORU[hedef]
    tr_k = train.withColumn("p", F.col(s).cast("double"))
    te_k = test.withColumn("p", F.col(s).cast("double"))
    esik = esik_sec(tr_k)
    sonuc["modeller"].append({"model": f"Kural ({s} > eşik)", "aile": "Kural", "esik": esik,
                              "oof_pr_auc": None, "train_pr_auc": round(pr_auc(tr_k), 4),
                              "test_pr_auc": round(pr_auc(te_k), 4) if sonuc["test_poz"] else None,
                              "train": sayim(tr_k, esik), "test": sayim(te_k, esik)})
    tahminler["Kural"] = te_k.select("src_ip", "pencere", "kat", "y", "p", "saldiri_turu").withColumn("esik", F.lit(esik))

    # --- her ailenin iç CV'de en iyisi ---
    for aile in ["LR", "RF", "GBT"]:
        en_iyi = max((r for r in ic if r["aile"] == aile), key=lambda r: r["oof_pr_auc"])
        esik = esik_sec(en_iyi["oof"])                         # eşik: train'in OOF tahminlerinden
        m = hat(aile, en_iyi["kur"](), en_iyi["agirlikli"]).fit(agirlik_ekle(train))
        tr_p, te_p = olasilik(m, train).cache(), olasilik(m, test).cache()
        satir = {"model": f'{en_iyi["ad"]}{" +ağırlık" if en_iyi["agirlikli"] else ""}', "aile": aile, "esik": esik,
                 "oof_pr_auc": en_iyi["oof_pr_auc"], "train_pr_auc": round(pr_auc(tr_p), 4),
                 "test_pr_auc": round(pr_auc(te_p), 4) if sonuc["test_poz"] else None,
                 "oof": sayim(en_iyi["oof"], esik), "train": sayim(tr_p, esik), "test": sayim(te_p, esik)}
        if aile != "LR":
            onem = m.stages[-1].featureImportances.toArray()
            satir["onem"] = {c: round(float(v), 3) for c, v in sorted(zip(OZELLIKLER, onem), key=lambda x: -x[1])}
        sonuc["modeller"].append(satir)
        tahminler[aile] = te_p.select("src_ip", "pencere", "kat", "y", "p", "saldiri_turu").withColumn("esik", F.lit(esik))
        tahminler[aile + "_model"] = m
    for r in ic:
        r["oof"].unpersist()
    return sonuc, tahminler


def tur_bazinda(tahmin):
    """Pozitif pencerelerin saldırı türüne göre yakalanma oranı."""
    return (tahmin.where("y = 1").groupBy("saldiri_turu")
                  .agg(F.count("*").alias("pencere"), F.sum((F.col("p") >= F.col("esik")).cast("int")).alias("yakalanan"))
                  .orderBy("saldiri_turu"))


def sayim_esikli(tahmin):
    """Her satır kendi katının eşiğiyle (esik kolonu) — iç içe CV'de katları birleştirmek için."""
    t = F.col("p") >= F.col("esik")
    r = tahmin.agg(F.sum((t & (F.col("y") == 1)).cast("int")).alias("tp"),
                   F.sum((t & (F.col("y") == 0)).cast("int")).alias("fp"),
                   F.sum((~t & (F.col("y") == 1)).cast("int")).alias("fn")).first()
    tp, fp, fn = r.tp or 0, r.fp or 0, r.fn or 0
    return {"tp": tp, "fp": fp, "fn": fn,
            "precision": round(tp / max(tp + fp, 1), 3), "recall": round(tp / max(tp + fn, 1), 3)}


def yanlis_alarmlar(tahmin):
    """Yanlış alarm veren pencereler: kim, ne zaman, içinde hangi etiketler vardı."""
    return (tahmin.where((F.col("y") == 0) & (F.col("p") >= F.col("esik")))
                  .select("src_ip", "pencere", F.coalesce("saldiri_turu", F.lit("BENIGN")).alias("pencerede_etiket"),
                          F.round("p", 3).alias("skor"))
                  .orderBy("pencere"))


# ----------------------------------------------------------------------------------------------
# Görülmemiş saldırı türü: bir türü (ya da aileyi) eğitimden tamamen çıkar, sadece onunla test et
# ----------------------------------------------------------------------------------------------
def tur_disarida(w, turler, konfigler, hedef="y_dos", negatif_kat=0, paralel=5):
    """turler: eğitimde HİÇ görülmeyecek saldırı türleri (ör. ["DoS slowloris"]).
    Test  = bu türlerin bütün pencereleri + bu türlerin bloklarındaki diğer pencereler
            + yanlış alarmı ölçmek için negatif_kat'ın saldırısız pencereleri.
    Train = geri kalan her şey; test bloklarına EMBARGO_DK'dan yakın pencereler atılır.
    Diğer türlerin negatif_kat'taki pozitifleri iki taraftan da çıkarılır (onlar 'görülmüş tür' sorusu)."""
    veri, _ = veri_hazirla(w, hedef)
    bu_tur = F.col("saldiri_turu").isin(turler) & (F.col("y") == 1)
    tur_blok = [r.blok for r in veri.where(bu_tur).select("blok").distinct().collect()]
    kat0_blok = [r.blok for r in veri.where(F.col("kat") == negatif_kat).select("blok").distinct().collect()]
    test_blok = sorted(set(tur_blok) | set(kat0_blok))
    once = F.floor((F.col("dakika") - EMBARGO_DK) / BLOK_DK)
    sonra = F.floor((F.col("dakika") + EMBARGO_DK) / BLOK_DK)
    test_mi = F.col("blok").isin(test_blok)
    yakin = once.isin(test_blok) | sonra.isin(test_blok)
    baska_tur_poz = (F.col("y") == 1) & ~F.col("saldiri_turu").isin(turler)
    train = veri.where(~test_mi & ~yakin).cache()
    test = veri.where(test_mi & ~baska_tur_poz).cache()
    assert train.where(bu_tur).count() == 0          # sızıntı kontrolü: dışarıdaki tür train'de yok

    ic_katlar = [k for k in range(5) if k != negatif_kat]
    ic = ic_cv(train, konfigler, ic_katlar, paralel)
    sonuc = {"disarida": turler, "train_n": train.count(), "train_poz": int(train.agg(F.sum("y")).first()[0] or 0),
             "train_turler": sorted(r.saldiri_turu for r in train.where("y = 1").select("saldiri_turu").distinct().collect()),
             "test_n": test.count(), "test_poz": int(test.agg(F.sum("y")).first()[0] or 0), "modeller": []}

    s = KURAL_SKORU[hedef]
    tr_k, te_k = train.withColumn("p", F.col(s).cast("double")), test.withColumn("p", F.col(s).cast("double"))
    esik = esik_sec(tr_k)
    def tur_say(t, e):
        return {r.saldiri_turu: f"{r.yakalanan}/{r.pencere}" for r in tur_bazinda(t.withColumn("esik", F.lit(e))).collect()}
    sonuc["modeller"].append({"model": "Kural", "aile": "Kural", "esik": esik, "test": sayim(te_k, esik),
                              "turler": tur_say(te_k, esik)})
    for aile in ["LR", "RF", "GBT"]:
        aday = [r for r in ic if r["aile"] == aile]
        if not aday:
            continue
        en_iyi = max(aday, key=lambda r: r["oof_pr_auc"])
        esik = esik_sec(en_iyi["oof"])
        m = hat(aile, en_iyi["kur"](), en_iyi["agirlikli"]).fit(agirlik_ekle(train))
        te_p = olasilik(m, test)
        sonuc["modeller"].append({"model": f'{en_iyi["ad"]}{" +ağırlık" if en_iyi["agirlikli"] else ""}',
                                  "aile": aile, "esik": esik, "oof_pr_auc": en_iyi["oof_pr_auc"],
                                  "test_pr_auc": round(pr_auc(te_p), 4), "test": sayim(te_p, esik),
                                  "turler": tur_say(te_p, esik)})
    for r in ic:
        r["oof"].unpersist()
    train.unpersist(); test.unpersist()
    return sonuc


# ----------------------------------------------------------------------------------------------
# Canlı akış için son model: lojistik regresyon → models/ (MLlib PipelineModel + ONNX) + eşik JSON'u
# ----------------------------------------------------------------------------------------------
CANLI_KONFIG = {"regParam": 0.001, "agirlikli": True}     # iç içe CV'de iki hedefte de en sık seçilen LR ayarı


def canli_model_egit(w, hedef, k=5):
    """1) Sabit ayarla 5 katlı zaman bloklu CV → katlar dışı (OOF) tahminler → karar eşiği (precision ≥ %90).
    2) Aynı ayarla BÜTÜN etiketli veride son model. Eşik OOF'tan geldiği için iyimser değil.
    Döner: (PipelineModel, bilgi sözlüğü). Model diske kaydedilir; sözlük eşiği ve değerlendirmeyi taşır."""
    veri, _ = veri_hazirla(w, hedef)
    kur = lambda: LogisticRegression(regParam=CANLI_KONFIG["regParam"], maxIter=200)
    oof = None
    for kat in range(k):
        tr, te = bol(veri, [kat])
        m = hat("LR", kur(), CANLI_KONFIG["agirlikli"]).fit(agirlik_ekle(tr))
        t = olasilik(m, te).select("y", "p", "saldiri_turu")
        oof = t if oof is None else oof.unionByName(t)
    oof = oof.cache()
    esik = esik_sec(oof)
    oof_sayim = sayim(oof, esik)
    son = hat("LR", kur(), CANLI_KONFIG["agirlikli"]).fit(agirlik_ekle(veri))
    # Akışta boş özellik gelirse job çökmesin: satır NaN olasılık alır, eşiği geçemez → alarm yok
    # (eğitim verisinde boş değer yok, bu ayar eğitimi etkilemez)
    son.stages[1].setHandleInvalid("keep")
    olcek, lr = son.stages[2], son.stages[3]
    esik = min(max(esik, 1e-6), 1 - 1e-6)
    return son, {"hedef": hedef, "ozellikler": OZELLIKLER, "on_filtre_n_akis": ON_FILTRE,
            "donusum": "z = (ln(1 + x) - ortalama) / std",
            "ortalama": [float(v) for v in olcek.mean.toArray()], "std": [float(v) for v in olcek.std.toArray()],
            "katsayi": [float(v) for v in lr.coefficients.toArray()], "sabit": float(lr.intercept),
            "esik_olasilik": esik, "esik_logit": math.log(esik / (1 - esik)),
            "oof_pr_auc": round(pr_auc(oof), 4), "oof": oof_sayim,
            "oof_turler": {r.saldiri_turu: f"{r.yakalanan}/{r.pencere}"
                           for r in tur_bazinda(oof.withColumn("esik", F.lit(esik))).collect()},
            "egitim_pencere": veri.count(), "egitim_pozitif": int(veri.agg(F.sum("y")).first()[0])}


from ml_ifade import logit_sql  # noqa: E402,F401  (geriye uyum: ml_hat.logit_sql)


def akis_parquet_yaz(spark, csv_glob, cikti_klasor):
    """Producer'ın okuduğu flows_100 / flows_25 parquet'leri: 01'deki kolonlar + ML özellikleri için akış kolonları."""
    a = akislari_oku(spark, csv_glob)
    raw_proto = F.col("protocol") if "protocol" in a.columns else F.lit(None).cast("int")
    cikis = a.select("ts", F.col("src_ip").alias("Source IP"), F.col("dst_ip").alias("Destination IP"),
                     F.col("dst_port").alias("Destination Port"), raw_proto.alias("Protocol"),
                     F.col("syn").alias("SYN Flag Count"), F.col("label").alias("Label"),
                     "src_port", "sure_sn", "iat_sn", "fwd_paket", "bwd_paket", "fwd_bayt", "bwd_bayt",
                     "paket_boyu", "rst", "fin")
    for ad, df in [("flows_100", cikis), ("flows_25", cikis.sample(fraction=0.25, seed=42))]:
        df.coalesce(1).sortWithinPartitions("ts").write.mode("overwrite").parquet(f"{cikti_klasor}/{ad}.parquet")
