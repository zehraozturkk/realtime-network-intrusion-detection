"""Sunum ve rapor için karşılaştırmalı grafikler.

Ham deney çıktılarından (results/) sayıları yeniden hesaplar, aynı stilde PNG üretir:
    results/grafikler/sunum/*.png

Çalıştırma (proje kökünden):
    python experiments/sunum_grafikleri.py

Renkler sabit: Flink = mavi, Spark = turuncu, üçüncü seri = yeşil-mavi.
Sayılar her grafikte doğrudan etiketlenir (açık renkler beyaz zeminde tek başına okunmasın diye).
"""
import json
from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

KOK = Path(__file__).resolve().parent.parent
R = KOK / "results"
ML = R / "deneyler_ml"
PYUDF = R / "deneyler_ml_pyudf"
CIKTI = R / "grafikler" / "sunum"
CIKTI.mkdir(parents=True, exist_ok=True)

# ---------------------------------------------------------------- stil
MAVI, TURUNCU, YESIL, MOR = "#257de0", "#f47230", "#00b894", "#6a4ce2"
GRI, METIN, IKINCIL = "#9c9c9c", "#191919", "#666666"
RENK = {"flink": MAVI, "spark": TURUNCU}

plt.rcParams.update({
    "figure.dpi": 100, "savefig.dpi": 200, "savefig.bbox": "tight",
    "font.size": 12, "axes.titlesize": 15, "axes.titleweight": "bold", "axes.titlelocation": "left",
    "axes.labelsize": 12, "axes.labelcolor": IKINCIL, "xtick.color": IKINCIL, "ytick.color": IKINCIL,
    "axes.edgecolor": "#cccccc", "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": "#e6e6e6", "grid.linewidth": 0.8, "axes.axisbelow": True,
    "legend.frameon": False, "legend.fontsize": 11, "lines.linewidth": 2.2, "lines.markersize": 8,
    "text.color": METIN,
})


def kaydet(fig, ad, alt=None):
    if alt:
        fig.text(0.0, -0.02, alt, fontsize=9.5, color=IKINCIL, ha="left", va="top", wrap=True)
    fig.savefig(CIKTI / ad, facecolor="white")
    plt.close(fig)
    print("  ✓", ad)


def cubuk_etiket(ax, cubuklar, metinler, renk=METIN, boyut=10):
    for c, m in zip(cubuklar, metinler):
        ax.annotate(m, (c.get_x() + c.get_width() / 2, c.get_height()), xytext=(0, 3),
                    textcoords="offset points", ha="center", va="bottom", fontsize=boyut, color=renk)


def uc_etiket(ax, x, y, metin, renk=METIN, dy=0, dx=8):
    ax.annotate(metin, (x, y), xytext=(dx, dy), textcoords="offset points",
                va="center", fontsize=10.5, color=renk, fontweight="bold")


# ---------------------------------------------------------------- veri
def meta(kok, motor, deney, kosu):
    return json.load(open(kok / motor / f"d{deney}" / kosu / "meta.json"))


def olay(m, ad):
    for o in m["olaylar"]:
        if o["olay"] == ad:
            return o["t_ms"]


def gecikme(kok, motor, deney, kosu, dosya="alerts.csv", q=50):
    yol = kok / motor / f"d{deney}" / kosu / dosya
    if not yol.exists():
        return None
    s = pd.read_csv(yol, usecols=["latency_ms"])["latency_ms"]
    return float(np.percentile(s, q)) / 1000 if len(s) else None


SERI3 = [  # (etiket, motor, dosya, renk, işaret, çizgi)
    ("Flink · exactly-once", "flink", "alerts.csv", MAVI, "o", "-"),
    ("Flink · saf işleme (uncommitted)", "flink", "alerts_uncommitted.csv", YESIL, "D", "--"),
    ("Spark · at-least-once", "spark", "alerts.csv", TURUNCU, "s", "-"),
]


# ================================================================ 1. Gecikme
def g1_gecikme():
    hizlar = [1000, 5000, 20000, 50000]
    fig, ax = plt.subplots(figsize=(10, 5.6))
    for ad, motor, dosya, renk, isaret, cizgi in SERI3:
        y = [gecikme(ML, motor, 1, f"hiz{h}_p2", dosya) for h in hizlar]
        ax.plot(hizlar, y, cizgi, marker=isaret, color=renk, label=ad)
        uc_etiket(ax, hizlar[-1], y[-1], f"{y[-1]:.1f} sn", dy={"alerts_uncommitted.csv": -10}.get(dosya, 0)
                  if motor == "flink" else 0)
    ax.set_xscale("log")
    ax.set_xticks(hizlar, ["1K", "5K", "20K", "50K"])
    ax.minorticks_off()
    ax.set_xlabel("Producer hızı (kayıt/sn)")
    ax.set_ylabel("Medyan (p50) alarm gecikmesi (sn)")
    ax.set_ylim(bottom=0)
    ax.set_title("Uçtan uca gecikme: Flink vs Spark")
    ax.legend(loc="upper right")
    kaydet(fig, "01_gecikme_hiz.png",
           "Deney 1 · paralellik 2, checkpoint 5 sn, Spark trigger 1 sn. Gecikme = alarmın tüketiciye ulaştığı an − penceredeki son "
           "kaydın Kafka'ya giriş anı.\nDüşük hızda gecikmeyi watermark belirliyor; Flink exactly-once ile uncommitted arasındaki fark "
           "checkpoint'te commit bekleme bedeli.")


# ================================================================ 2. Throughput
def g2_throughput():
    ps = [1, 2, 4, 8]
    fig, eksen = plt.subplots(1, 2, figsize=(13, 5.4), sharey=True)
    for ax, veri in zip(eksen, ["100", "25"]):
        w = 0.38
        for j, motor in enumerate(["flink", "spark"]):
            v = [meta(ML, motor, 2, f"veri{veri}_p{p}")["is_hizi"] for p in ps]
            x = np.arange(len(ps)) + (j - 0.5) * (w + 0.02)
            c = ax.bar(x, [a / 1000 for a in v], width=w, color=RENK[motor], label=motor.capitalize())
            cubuk_etiket(ax, c, [f"{a / 1000:.0f}K" for a in v], boyut=9.5)
        ax.set_xticks(range(len(ps)), [f"p={p}" for p in ps])
        ax.set_xlabel("Paralellik")
        ax.set_title(f"Veri %{veri}" + (" (2,83 M kayıt)" if veri == "100" else " (0,71 M kayıt)"), fontsize=13)
        ax.grid(axis="x", visible=False)
    eksen[0].set_ylabel("İşleme hızı (bin kayıt/sn)")
    eksen[0].legend(loc="upper left")
    fig.suptitle("Throughput ve paralellik", x=0.01, ha="left", fontsize=16, fontweight="bold")
    fig.tight_layout()
    kaydet(fig, "02_throughput_paralellik.png",
           "Deney 2 · veri Kafka'ya önceden yüklendi, motor en yüksek hızında işledi. Flink: Docker, 2 TaskManager × 4 slot. "
           "Spark: Docker standalone küme.")


# ================================================================ 3. Backpressure
def bekleyen(motor, kosu):
    d = ML / motor / "d3" / kosu
    yaz = pd.read_csv(d / "kafka_uc.csv")[["t_ms", "kafka_toplam"]].sort_values("t_ms")
    if motor == "flink":
        m = pd.read_csv(d / "flink_metrik.csv")
        oku = (m[(m.metrik == "numRecordsOut") & m.vertex_adi.str.startswith("Source")]
               .groupby("t_ms")["sum"].max().rename("okunan").reset_index())
    else:
        m = pd.read_csv(d / "spark_metrik.csv").sort_values("wall_ms")
        oku = pd.DataFrame({"t_ms": m.wall_ms, "okunan": m.numInputRows.cumsum()})
    oku = oku.sort_values("t_ms")
    j = pd.merge_asof(yaz, oku, on="t_ms").dropna()
    j = j[j.t_ms <= oku.t_ms.max() + 1000]  # son ilerleme raporundan sonrası bilinmiyor
    t0 = olay(meta(ML, motor, 3, kosu), "producer_basladi")
    return (j.t_ms - t0) / 1000, (j.kafka_toplam - j.okunan) / 1e6


def g3_backpressure():
    fig, ax = plt.subplots(figsize=(12, 5.8))
    seriler = [("flink", "rampa_p2", "Flink", MAVI, "-"),
               ("flink", "rampa_p2_zincirsiz", "Flink (operatör zinciri kırık)", YESIL, "--"),
               ("spark", "rampa_p2", "Spark (mikro-batch)", TURUNCU, "-")]
    # rampa bölgeleri
    ax.axvspan(0, 240, color="#f4f4f4", lw=0, zorder=0)
    ax.axvspan(240, 280, color="#fde3d6", lw=0, zorder=0)
    ax.text(120, 0.97, "rampa 5K → 200K kayıt/sn", transform=ax.get_xaxis_transform(),
            ha="center", va="top", fontsize=10, color=IKINCIL)
    ax.text(260, 0.97, "sınırsız\n~1,7M/sn", transform=ax.get_xaxis_transform(),
            ha="center", va="top", fontsize=9.5, color=IKINCIL)
    konum = {"rampa_p2_zincirsiz": (330, 31, "flink"), "rampa_p2": None}
    for motor, kosu, ad, renk, cizgi in seriler:
        t, b = bekleyen(motor, kosu)
        m = meta(ML, motor, 3, kosu)
        ys = m.get("yetisme_sn")
        bitis = (olay(m, "producer_bitti") - olay(m, "producer_basladi")) / 1000 + ys
        yet = next(o for o in m["olaylar"] if o["olay"] == "motor_yetisti")
        kalan = max(yet["gonderilen"] - yet["islenen"], 0) / 1e6      # süre sınırında hâlâ kuyrukta olan
        if motor == "spark":
            # Spark yalnızca batch bitince ilerleme yazar: basamak çizgi. Son kayıtlı batch'ten sonra
            # ilerleme raporu yok; kuyruğun boşaldığı an meta'daki motor_yetisti olayından.
            ax.step(t, b, where="post", color=renk, label=ad)
            ax.plot([t.iloc[-1], bitis], [b.iloc[-1], kalan], ":", color=renk, lw=2)
            ax.annotate("noktalı: ilerleme raporu yok\n(dev mikro-batch'ler, ~20M kayıt)", (640, 26),
                        fontsize=9.5, color=IKINCIL, ha="left")
        else:
            ax.plot(t, b, cizgi, color=renk, label=ad)
        ax.plot([bitis], [kalan], marker="X" if kalan else "o", color=renk, ms=9 if kalan else 7,
                clip_on=False, zorder=5)
        i = int(np.argmax(b.values))
        yer = {("flink", "rampa_p2"): (300, 41), ("flink", "rampa_p2_zincirsiz"): (215, 17),
               ("spark", "rampa_p2"): (360, 52)}[(motor, kosu)]
        son = (f"{ys:.0f} sn'de yetişemedi\nson raporda {kalan:.1f} M kuyrukta" if kalan else f"yetişme {ys:.0f} sn")
        ax.annotate(f"zirve {b.iloc[i]:.1f} M\n{son}", yer, fontsize=10.5,
                    fontweight="bold", color=METIN, ha="left" if yer[0] > 280 else "right")
    ax.axvline(280, color=GRI, lw=1.2, ls=":")
    ax.set_xlim(0, 920)
    ax.set_xlabel("Producer başladıktan sonra (sn)  ·  nokta = kuyruğun boşaldığı an, X = süre sınırı (600 sn)")
    ax.set_ylabel("Kafka'da bekleyen kayıt (milyon)")
    ax.set_ylim(0, 60)
    ax.set_title("Backpressure: yük rampasında biriken iş")
    ax.legend(loc="upper right")
    kaydet(fig, "03_backpressure.png",
           "Deney 3 · producer hızı her 40 sn'de artıyor, paralellik 2, ~70M kayıt. Bekleyen = Kafka'ya yazılan − motorun okuduğu. "
           "Yetişme = producer bittikten sonra kuyruğun boşalma süresi.\nKafka tampon görevi görüyor: veri kaybolmuyor, gecikiyor. "
           "Flink'te operatör zincirini kırmak aşamaları boru hattı gibi paralel çalıştırıyor.")


# ================================================================ 4. Checkpoint
def g4_checkpoint():
    ck = [1, 5, 10]
    fig, ax = plt.subplots(figsize=(10, 5.6))
    for ad, motor, dosya, renk, isaret, cizgi in SERI3:
        y50 = [gecikme(ML, motor, 4, f"ckpt{c}s", dosya, 50) for c in ck]
        y95 = [gecikme(ML, motor, 4, f"ckpt{c}s", dosya, 95) for c in ck]
        ax.fill_between(ck, y50, y95, color=renk, alpha=0.10, lw=0)
        ax.plot(ck, y50, cizgi, marker=isaret, color=renk, label=ad)
        uc_etiket(ax, ck[-1], y50[-1], f"{y50[-1]:.1f} sn")
    ax.set_xticks(ck, ["1 sn", "5 sn", "10 sn"])
    ax.set_xlabel("Checkpoint aralığı (Spark'ta trigger aralığı)")
    ax.set_ylabel("Alarm gecikmesi (sn)")
    ax.set_ylim(bottom=0)
    ax.set_title("Checkpoint aralığı gecikmeyi nasıl etkiliyor?")
    ax.legend(loc="upper left")
    kaydet(fig, "04_checkpoint.png",
           "Deney 4 · sabit 20K kayıt/sn, paralellik 2. Çizgi = p50, gölge = p50–p95 aralığı. "
           "Flink exactly-once'ta alarm ancak bir sonraki checkpoint'te görünür.")


# ================================================================ 5. Toparlanma
def oran_serisi(motor, kosu):
    d = ML / motor / "d5" / kosu
    m = meta(ML, motor, 5, kosu)
    t0 = olay(m, "producer_basladi")
    if motor == "flink":
        f = pd.read_csv(d / "flink_metrik.csv")
        s = (f[(f.metrik == "numRecordsOut") & f.vertex_adi.str.startswith("Source")]
             .groupby("t_ms")["sum"].max().sort_index())
        # yeniden başlatmada sayaç sıfırlanır → farkı sadece artışlarda al
        fark = s.diff().clip(lower=0)
        dt = pd.Series(s.index, index=s.index).diff() / 1000
        oran = (fark / dt).dropna()
        return (oran.index - t0) / 1000, oran.values / 1000
    f = pd.read_csv(d / "spark_metrik.csv").sort_values("wall_ms")
    dt = f.wall_ms.diff() / 1000
    f = f.assign(oran=f.numInputRows / dt).dropna()
    f = f[f.wall_ms > t0]
    return (f.wall_ms - t0) / 1000, f.oran / 1000


def g5_toparlanma():
    fig, eksen = plt.subplots(2, 1, figsize=(11, 6.8), sharex=True)
    for ax, motor in zip(eksen, ["flink", "spark"]):
        m = meta(ML, motor, 5, "olum")
        t0 = olay(m, "producer_basladi")
        t, y = oran_serisi(motor, "olum")
        t, y = np.asarray(t), np.asarray(y)
        if motor == "spark":
            ax.step(t, y, where="pre", color=RENK[motor], lw=1.8)
        else:
            ax.plot(t, y, color=RENK[motor], lw=1.8)
        olum = (olay(m, "isci_olduruldu") - t0) / 1000
        top = (olay(m, "job_toparlandi") - t0) / 1000
        # işlemenin gerçekten yeniden başladığı an: ölümden sonra ilk kayda değer hız
        sonra = t[(t > olum + 0.5) & (y > 1)]
        isle = sonra[0] if motor == "flink" else top
        ax.axvspan(olum, isle, color="#ec4647", alpha=0.12, lw=0)
        ax.axvline(olum, color="#ec4647", lw=1.4)
        if motor == "flink":
            metin = (f"işçi öldürüldü\n+{top - olum:.1f} sn: iş yeniden RUNNING\n"
                     f"+{isle - olum:.1f} sn: kayıt işlenmeye başladı")
        else:
            metin = f"worker öldürüldü\n+{top - olum:.1f} sn: diğer worker'da\ndevam etti"
        ax.text(isle + 1.5, 0.45, metin, transform=ax.get_xaxis_transform(), fontsize=10.5,
                color=METIN, va="center", bbox=dict(facecolor="white", edgecolor="none", pad=2))
        ax.set_ylim(0, max(11, float(np.nanmax(y)) * 1.08))
        ax.set_title({"flink": "Flink (TaskManager docker kill, son checkpoint'ten dönüş)",
                      "spark": "Spark (executor'ın worker'ı docker kill, kalan worker'da devam)"}[motor], fontsize=12.5)
        ax.set_ylabel("İşlenen\n(bin kayıt/sn)")
        ax.set_ylim(bottom=0)
    eksen[1].set_xlabel("Producer başladıktan sonra (sn)")
    eksen[1].set_xlim(0, 190)
    fig.suptitle("Hata toleransı: işçi ölümü ve toparlanma", x=0.01, ha="left", fontsize=16, fontweight="bold")
    fig.tight_layout()
    kaydet(fig, "05_toparlanma.png",
           "Deney 5 · 10K kayıt/sn, 180 sn, 60. sn'de işçi öldürüldü. Kırmızı bant: ölümden kayıt işlenmeye yeniden başlanana kadar.\n"
           "Flink: ~10 sn ölümün heartbeat ile fark edilmesi, sonra yeni slot ayırma ve checkpoint'ten state yükleme. "
           "Spark: driver executor kaybını hemen görüyor, task'ları kalan worker'a veriyor.\nToparlanma sonrası sıçrama: Kafka'da biriken kayıtların hızla işlenmesi.")


# ================================================================ 6. Spark küme ölçekleme
def g6_kume_olcekleme():
    kb = pd.DataFrame(json.load(open(R / "kume_benchmark.json")))
    kb = kb[kb.onbellek]
    cek = [2, 4, 8]
    fig, ax = plt.subplots(figsize=(10, 5.6))
    w = 0.38
    for j, (tur, ad, renk) in enumerate([("local", "Tek makine · local[n] (dikey)", GRI),
                                         ("kume", "Docker küme · n/2 worker (yatay)", TURUNCU)]):
        v = [kb[(kb.tur == tur) & (kb.cekirdek == c)].medyan_sn.iloc[0] for c in cek]
        x = np.arange(3) + (j - 0.5) * (w + 0.02)
        c = ax.bar(x, v, width=w, color=renk, label=ad)
        cubuk_etiket(ax, c, [f"{a:.1f} sn" for a in v])
    ax.set_xticks(range(3), ["2 çekirdek\n(1 worker)", "4 çekirdek\n(2 worker)", "8 çekirdek\n(4 worker)"])
    ax.set_ylabel("EDA hattı süresi, medyan (sn)")
    ax.grid(axis="x", visible=False)
    ax.set_title("Spark güçlü ölçekleme: aynı iş, daha çok çekirdek")
    ax.set_ylim(0, 17)
    ax.legend(loc="upper center", ncol=2)
    kaydet(fig, "06_spark_guclu_olcekleme.png",
           "Aynı EDA hattı (okuma → temizlik → pencere tablosu, 195 bin pencere), cache'li. Aynı 8 Docker CPU'su paylaşılıyor; "
           "küme düzeninde 4 worker'a çıkınca ağ/shuffle maliyeti kazancı yiyor.")


def g6b_zayif_olcekleme():
    kz = pd.DataFrame(json.load(open(R / "kume_zayif.json")))
    fig, ax = plt.subplots(figsize=(10, 5.6))
    for tur, ad, renk, isaret in [("local", "Tek makine · local[n]", GRI, "o"), ("kume", "Docker küme", TURUNCU, "s")]:
        d = kz[kz.tur == tur].sort_values("kat")
        verim = d.medyan_sn.iloc[0] / d.medyan_sn * 100
        ax.plot(d.kat, verim, marker=isaret, color=renk, label=ad)
        for x, y in zip(d.kat, verim):
            ax.annotate(f"%{y:.0f}", (x, y), xytext=(0, 9 if tur == "local" else -16),
                        textcoords="offset points", ha="center", fontsize=10.5, color=METIN)
    ax.axhline(100, color=GRI, lw=1, ls=":")
    ax.text(4.05, 100, "ideal", va="center", fontsize=10, color=IKINCIL)
    ax.set_xticks([1, 2, 4], ["1× veri\n2 çekirdek", "2× veri\n4 çekirdek", "4× veri\n8 çekirdek"])
    ax.set_ylabel("Zayıf ölçekleme verimi (%)")
    ax.set_ylim(0, 115)
    ax.set_title("Spark zayıf ölçekleme: veri ve kaynak birlikte büyüyor")
    ax.legend(loc="lower left")
    kaydet(fig, "06b_spark_zayif_olcekleme.png",
           "Verim = t(1×) / t(k×). %100 = veri k kat büyürken süre sabit kaldı. Tüm düzenler aynı 8 Docker CPU'sunu paylaşıyor.")


# ================================================================ 7. MLlib paralelliği
def g7_mllib():
    s = json.load(open(R / "mllib_paralel.json"))
    ip_ad = {ip: f"Worker {i + 1} ({ip})" for i, ip in enumerate(sorted(s["executor"].values()))}
    lr = [e for e in s["egitim"] if e["model"].startswith("LR")]
    ps = [e["partition"] for e in lr]

    fig, eksen = plt.subplots(1, 2, figsize=(13, 5.4), gridspec_kw={"width_ratios": [1.3, 1]})
    ax = eksen[0]
    alt = np.zeros(len(ps))
    for ip, renk in zip(sorted(ip_ad), [YESIL, MOR]):
        v = np.array([e["task_executor"].get(ip, 0) for e in lr])
        ax.bar(range(len(ps)), v, bottom=alt, color=renk, width=0.6, label=ip_ad[ip], edgecolor="white", linewidth=2)
        for i, (a, b) in enumerate(zip(alt, v)):
            if b:
                ax.text(i, a + b / 2, str(b), ha="center", va="center", fontsize=10.5, color="white", fontweight="bold")
        alt += v
    ax.set_xticks(range(len(ps)), [f"{p} partition" for p in ps])
    ax.set_ylabel("fit() sırasında çalışan task sayısı")
    ax.grid(axis="x", visible=False)
    ax.set_title("Lojistik regresyon eğitimi iki worker'a dağılıyor", fontsize=13)
    ax.legend(loc="upper left")

    ax = eksen[1]
    for model, renk, isaret in [("LR", MAVI, "o"), ("RF", TURUNCU, "s")]:
        d = [e for e in s["egitim"] if e["model"].startswith(model)]
        ax.plot([e["partition"] for e in d], [e["medyan_sn"] for e in d], marker=isaret, color=renk,
                label={"LR": "Lojistik regresyon", "RF": "Random forest"}[model])
    ax.set_xscale("log", base=2)
    ax.set_xticks(ps, [str(p) for p in ps])
    ax.minorticks_off()
    ax.set_xlabel("Partition sayısı")
    ax.set_ylabel("Eğitim süresi, medyan (sn)")
    ax.set_ylim(bottom=0)
    ax.set_title("Eğitim süresi", fontsize=13)
    ax.legend(loc="lower left")
    fig.suptitle("Spark MLlib: veri paralel eğitim (Docker kümesi, 2 worker × 2 çekirdek)",
                 x=0.01, ha="left", fontsize=16, fontweight="bold")
    fig.tight_layout()
    kaydet(fig, "07_mllib_veri_paralel.png",
           f"LR'nin her iterasyonu bir treeAggregate job'u: driver ağırlıkları yollar, executor'lar kendi partition'larında kısmi gradyanı "
           f"hesaplar ({lr[0]['lr_iterasyon']} iterasyon → {lr[0]['treeAggregate_job']} job).\nVeri küçük (~21 bin pencere): "
           "süre partition arttıkça belirgin kısalmıyor, koordinasyon maliyeti baskın. Kanıt olan dağılım.")


def g8_model_paralel():
    mp = json.load(open(R / "mllib_paralel.json"))["model_paralelligi"]
    z = {k: [pd.Timestamp(a.replace("GMT", "")) for a in v] for k, v in mp["job_zaman_araliklari"].items() if v}
    t0 = min(a for a, _ in z.values())
    fig, eksen = plt.subplots(1, 2, figsize=(13, 4.4), gridspec_kw={"width_ratios": [1.6, 1]})
    ax = eksen[0]
    for i, (k, (a, b)) in enumerate(sorted(z.items(), key=lambda x: float(x[0]))):
        ax.barh(i, (b - a).total_seconds(), left=(a - t0).total_seconds(), color=MAVI, height=0.55)
        ax.text((b - t0).total_seconds() + 0.03, i, f"{(b - a).total_seconds():.2f} sn", va="center", fontsize=10)
    ax.set_yticks(range(len(z)), [f"regParam = {k}" for k in sorted(z, key=float)])
    ax.invert_yaxis()
    ax.set_xlabel("İlk job'dan itibaren (sn)")
    ax.grid(axis="y", visible=False)
    ax.set_title("4 ayar aynı anda eğitiliyor: job'lar üst üste biniyor", fontsize=13)

    ax = eksen[1]
    c = ax.bar([0, 1], [mp["sirayla_sn"], mp["ayni_anda_sn"]], color=[GRI, MAVI], width=0.55)
    cubuk_etiket(ax, c, [f"{mp['sirayla_sn']:.2f} sn", f"{mp['ayni_anda_sn']:.2f} sn"], boyut=11)
    ax.set_xticks([0, 1], ["Sırayla", "Aynı anda\n(ThreadPool)"])
    ax.set_ylabel("Toplam süre (sn)")
    ax.grid(axis="x", visible=False)
    ax.set_ylim(0, mp["sirayla_sn"] * 1.2)
    ax.set_title(f"{mp['sirayla_sn'] / mp['ayni_anda_sn']:.2f}× hızlanma", fontsize=13)
    fig.suptitle("Spark MLlib: model paralelliği (hiperparametre araması)", x=0.01, ha="left",
                 fontsize=16, fontweight="bold")
    fig.tight_layout()
    kaydet(fig, "08_mllib_model_paralel.png",
           "Driver'da 4 iş parçacığı aynı anda fit() çağırıyor; Spark zamanlayıcısı job'larını kümedeki boş çekirdeklere dağıtıyor.")


# ================================================================ 9. Flink slot dağılımı
def g9_flink_slot():
    s = json.load(open(R / "flink_slot_dagilimi.json"))
    ilk = {}
    for o in s["olcumler"]:
        ilk.setdefault(o["paralellik"], o["slotlar"])
    ps = sorted(ilk)
    tm = sorted({t for v in ilk.values() for t in v})
    fig, ax = plt.subplots(figsize=(10, 5.4))
    alt = np.zeros(len(ps))
    for t, renk in zip(tm, [YESIL, MOR]):
        v = np.array([ilk[p][t]["dolu_slot"] for p in ps])
        ad = t.replace("proje-taskmanager-", "TaskManager ")
        ax.bar(range(len(ps)), v, bottom=alt, color=renk, width=0.55, label=f"{ad} (4 slot)",
               edgecolor="white", linewidth=2)
        for i, (a, b) in enumerate(zip(alt, v)):
            if b:
                ax.text(i, a + b / 2, f"{b} slot", ha="center", va="center", fontsize=11, color="white", fontweight="bold")
        alt += v
    ax.axhline(4, color=GRI, ls=":", lw=1.2)
    ax.text(1.0, 4.15, "tek TaskManager kapasitesi (4 slot)", fontsize=9.5, color=IKINCIL, ha="center", va="bottom")
    ax.set_xticks(range(len(ps)), [f"paralellik {p}" for p in ps])
    ax.set_ylabel("Dolu slot sayısı")
    ax.set_ylim(0, 9)
    ax.grid(axis="x", visible=False)
    ax.set_title("Flink: paralellik arttıkça iş ikinci TaskManager'a taşıyor")
    ax.legend(loc="upper left")
    kaydet(fig, "09_flink_slot_dagilimi.png",
           "Flink REST API, 3 tekrarda da aynı dağılım. Slot paylaşımı sayesinde tüm operatör zinciri bir slotta koşar; "
           "p ≤ 4 tek TaskManager'a sığar, p = 8 iki makineye yayılır.")


# ================================================================ 10. Flink Java UDF vs Python UDF
def g10_udf():
    ps = [1, 2, 4, 8]
    fig, eksen = plt.subplots(1, 2, figsize=(13, 5.4))
    ax = eksen[0]
    w = 0.27
    seriler = [("Flink · Java UDF (ONNX, JVM içi)", ML, "flink", MAVI),
               ("Flink · Python UDF (PyFlink)", PYUDF, "flink", YESIL),
               ("Spark · MLlib", ML, "spark", TURUNCU)]
    for j, (ad, kok, motor, renk) in enumerate(seriler):
        v = [meta(kok, motor, 2, f"veri100_p{p}")["is_hizi"] / 1000 for p in ps]
        x = np.arange(4) + (j - 1) * (w + 0.015)
        c = ax.bar(x, v, width=w, color=renk, label=ad)
        cubuk_etiket(ax, c, [f"{a:.0f}" for a in v], boyut=9)
    ax.set_xticks(range(4), [f"p={p}" for p in ps])
    ax.set_xlabel("Paralellik")
    ax.set_ylabel("İşleme hızı (bin kayıt/sn)")
    ax.grid(axis="x", visible=False)
    ax.set_title("Throughput (veri %100)", fontsize=13)
    ax.legend(loc="upper left", fontsize=10)

    ax = eksen[1]
    hizlar = [1000, 5000, 20000, 50000]
    for ad, kok, motor, renk, isaret in [("Flink · Java UDF", ML, "flink", MAVI, "o"),
                                         ("Flink · Python UDF", PYUDF, "flink", YESIL, "D"),
                                         ("Spark · MLlib", ML, "spark", TURUNCU, "s")]:
        y = [gecikme(kok, motor, 1, f"hiz{h}_p2") for h in hizlar]
        ax.plot(hizlar, y, marker=isaret, color=renk, label=ad)
    ax.set_xscale("log")
    ax.set_xticks(hizlar, ["1K", "5K", "20K", "50K"])
    ax.minorticks_off()
    ax.text(0.97, 0.55, "Gecikmede fark yok:\nbelirleyen pencere + watermark,\nmodel çıkarımı değil",
            transform=ax.transAxes, ha="right", fontsize=10.5, color=IKINCIL)
    ax.set_xlabel("Producer hızı (kayıt/sn), paralellik 2")
    ax.set_ylabel("p50 gecikme (sn)")
    ax.set_ylim(bottom=0)
    ax.set_title("Gecikme", fontsize=13)
    fig.suptitle("Modeli akışa gömmenin yolu: Java UDF vs Python UDF vs MLlib", x=0.01, ha="left",
                 fontsize=16, fontweight="bold")
    fig.tight_layout()
    kaydet(fig, "10_ml_cikarim_yolu.png",
           "Aynı lojistik regresyon modeli. Flink'te ONNX'e aktarılıp Java UDF (JVM içi) ya da PyFlink pandas UDF (ayrı Python süreci) "
           "ile, Spark'ta MLlib PipelineModel ile uygulanıyor.")


# ================================================================ 11. Özet tablo
def g11_ozet():
    def mt(motor, d, k, alan):
        return meta(ML, motor, d, k).get(alan)

    def isleme_basla():
        m = meta(ML, "flink", 5, "olum")
        olum = (olay(m, "isci_olduruldu") - olay(m, "producer_basladi")) / 1000
        t, y = map(np.asarray, oran_serisi("flink", "olum"))
        return t[(t > olum + 0.5) & (y > 1)][0] - olum

    def top(motor):
        m = meta(ML, motor, 5, "olum")
        return (olay(m, "job_toparlandi") - olay(m, "isci_olduruldu")) / 1000

    satirlar = [
        ("p50 gecikme · 20K kayıt/sn", f"{gecikme(ML, 'flink', 1, 'hiz20000_p2'):.1f} sn",
         f"{gecikme(ML, 'spark', 1, 'hiz20000_p2'):.1f} sn"),
        ("Throughput · veri %100, p=4", f"{mt('flink', 2, 'veri100_p4', 'is_hizi') / 1000:.0f}K kayıt/sn",
         f"{mt('spark', 2, 'veri100_p4', 'is_hizi') / 1000:.0f}K kayıt/sn"),
        ("Rampa sonrası yetişme", f"{mt('flink', 3, 'rampa_p2', 'yetisme_sn'):.0f} sn",
         "> 600 sn (yetişemedi)" if mt('spark', 3, 'rampa_p2', 'yetisme_sn') >= 600
         else f"{mt('spark', 3, 'rampa_p2', 'yetisme_sn'):.0f} sn"),
        ("Checkpoint 1 → 10 sn, p50",
         f"{gecikme(ML, 'flink', 4, 'ckpt1s'):.1f} → {gecikme(ML, 'flink', 4, 'ckpt10s'):.1f} sn",
         f"{gecikme(ML, 'spark', 4, 'ckpt1s'):.1f} → {gecikme(ML, 'spark', 4, 'ckpt10s'):.1f} sn"),
        ("İşçi ölümünden toparlanma", f"{top('flink'):.1f} sn  (kayıt işleme: {isleme_basla():.1f} sn)", f"{top('spark'):.1f} sn"),
        ("Çıktı garantisi", "exactly-once", "at-least-once"),
        ("İşleme modeli", "kayıt bazlı, sürekli", "mikro-batch"),
    ]
    fig, ax = plt.subplots(figsize=(10, 0.62 * len(satirlar) + 1.2))
    ax.axis("off")
    ax.text(0.0, 1.0, "Ölçüt", fontsize=12, color=IKINCIL, fontweight="bold", transform=ax.transAxes, va="bottom")
    ax.text(0.52, 1.0, "Flink", fontsize=13, color=MAVI, fontweight="bold", transform=ax.transAxes, va="bottom")
    ax.text(0.78, 1.0, "Spark", fontsize=13, color=TURUNCU, fontweight="bold", transform=ax.transAxes, va="bottom")
    n = len(satirlar)
    for i, (a, f, s) in enumerate(satirlar):
        y = 1 - (i + 1) / (n + 0.3)
        ax.axhline(y + 0.5 / (n + 0.3), color="#e6e6e6", lw=0.8, xmin=0, xmax=1)
        ax.text(0.0, y, a, fontsize=12, transform=ax.transAxes, va="center")
        ana, _, ek = f.partition("  ")
        ax.text(0.52, y + (0.022 if ek else 0), ana, fontsize=12, transform=ax.transAxes, va="center", fontweight="bold")
        if ek:
            ax.text(0.52, y - 0.035, ek, fontsize=9.5, transform=ax.transAxes, va="center", color=IKINCIL)
        ax.text(0.78, y, s, fontsize=12, transform=ax.transAxes, va="center", fontweight="bold")
    ax.set_title("Özet: Flink vs Spark Structured Streaming (ML tespit hattı)", pad=26)
    kaydet(fig, "11_ozet_tablo.png")


if __name__ == "__main__":
    print("Grafikler →", CIKTI)
    for f in [g1_gecikme, g2_throughput, g3_backpressure, g4_checkpoint, g5_toparlanma,
              g6_kume_olcekleme, g6b_zayif_olcekleme, g7_mllib, g8_model_paralel, g9_flink_slot, g10_udf, g11_ozet]:
        f()
