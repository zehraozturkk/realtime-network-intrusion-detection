"""
CIC-IDS2017 akışlarını (ml_model_disa_aktar.py'nin yazdığı zamana göre sıralı parquet) Kafka "flows" topic'ine
belirli bir hızda basar. Bu bir veri hazırlığı değil, canlı trafik simülasyonudur.

Her kayıt (JSON):
  seq          global sıra numarası (kayıp / çift kontrolü için)
  event_ms     akışın gerçek zaman damgası (epoch ms, UTC)  → motorlarda event-time
  src_ip, dst_ip, dst_port, protocol, syn
  label        gerçek etiket (BENIGN, PortScan, DoS Hulk ...)   ┐ sadece doğruluk ölçümü için;
  is_portscan  label == PortScan → 1                            │ tespit modeli bunları
  is_dos       label içinde "dos" (DoS*, DDoS) → 1              ┘ KULLANMAZ
  ingest_ms    kaydın Kafka'ya verildiği an (epoch ms)  → gecikme = alarm anı − ingest_ms

Örnekler
  python producer.py --hiz 10000 --sure 120                     # 10K kayıt/sn, 120 sn
  python producer.py --kademe 5000:60,10000:60,20000:60         # backpressure rampası
  python producer.py --hiz 0 --veri 25 --segment tum            # olabildiğince hızlı, tüm %25 veri
  python producer.py --hiz 10000 --adet 600000 --segment saldiri

--segment saldiri: saldırı içeren dilimler (Çar 05:50–08:25 DoS, Cum 09:55–13:20 PortScan+DDoS, UTC) ~896K kayıt
--segment yogun  : sadece alarm üreten dakikalar (Hulk, PortScan'in yoğun kısmı, DDoS) ~648K kayıt
--segment tum    : tüm hafta (throughput deneyi)
Kısa deneylerde de alarm üretilsin diye. Segment bitince veri başa sarar ve event_ms ileri kaydırılır
(--dongu), böylece event-time hep ileri gider ve geç kayıt oluşmaz.
"""
import argparse
import json
import os
import sys
import time

import numpy as np
import pyarrow.parquet as pq
from confluent_kafka import Producer

BURADA = os.path.dirname(os.path.abspath(__file__))
SEGMENTLER = {
    "tum": None,
    "saldiri": [("2017-07-05 05:50", "2017-07-05 08:25"), ("2017-07-07 09:55", "2017-07-07 13:20")],
    # Sadece alarm üreten dakikalar (+ çevresi): düşük hızlarda bile kısa sürede alarm görülsün diye
    "yogun": [("2017-07-05 07:42", "2017-07-05 08:22"), ("2017-07-07 11:48", "2017-07-07 12:26"),
              ("2017-07-07 12:55", "2017-07-07 13:15")],
}
DAKIKA_MS = 60_000
ML_KOLONLAR = ["src_port", "sure_sn", "iat_sn", "fwd_paket", "bwd_paket", "fwd_bayt", "bwd_bayt", "paket_boyu",
               "rst", "fin"]


def veri_yukle(veri, segment):
    yol = os.path.join(BURADA, "data", f"flows_{veri}.parquet")
    t = pq.read_table(yol)
    ts = t.column("ts").to_numpy().astype("datetime64[ms]").astype(np.int64)
    sutun = {
        "src": t.column("Source IP").to_pylist(),
        "dst": t.column("Destination IP").to_pylist(),
        "port": t.column("Destination Port").fill_null(-1).to_numpy(),
        "proto": t.column("Protocol").fill_null(-1).to_numpy(),
        "syn": t.column("SYN Flag Count").fill_null(-1).to_numpy(),
        "label": t.column("Label").to_pylist(),
    }
    # ML özellikleri için akış kolonları (experiments/ml_model_disa_aktar.py parquet'e ekler). Eski parquet'te yoksa
    # gönderilmez; ML job'u (detect_ml.sql, detect_spark.py) bunlara ihtiyaç duyar.
    ek = [c for c in ML_KOLONLAR if c in t.column_names]
    ek_deger = {c: t.column(c).to_pylist() for c in ek}
    sira = np.argsort(ts, kind="stable")          # parquet zaten sıralı; garanti olsun
    maske = np.ones(len(ts), dtype=bool)
    if SEGMENTLER[segment]:
        maske[:] = False
        for bas, son in SEGMENTLER[segment]:
            b = np.datetime64(bas, "ms").astype(np.int64)
            s = np.datetime64(son, "ms").astype(np.int64)
            maske |= (ts >= b) & (ts < s)
    idx = sira[maske[sira]]
    # Satırları önceden JSON parçasına çevir: gönderim döngüsünde sadece seq ve ingest_ms eklenir
    etiket_json = {l: json.dumps(l) for l in set(sutun["label"])}
    govde, olay = [], ts[idx].tolist()
    for i in idx.tolist():
        l = sutun["label"][i]
        govde.append('"src_ip":"%s","dst_ip":"%s","dst_port":%d,"protocol":%d,"syn":%d,'
                     '"label":%s,"is_portscan":%d,"is_dos":%d'
                     % (sutun["src"][i], sutun["dst"][i], sutun["port"][i], sutun["proto"][i],
                        sutun["syn"][i], etiket_json[l], l == "PortScan", "dos" in l.lower())
                     + "".join(',"%s":%s' % (c, _sayi(ek_deger[c][i])) for c in ek))
    return olay, govde


def _sayi(x):
    if x is None or x != x:
        return "null"
    return "%d" % x if float(x).is_integer() and abs(x) < 1e15 else "%.6g" % x


def kademe_coz(a):
    if a.kademe:
        return [(int(h), float(s)) for h, s in (p.split(":") for p in a.kademe.split(","))]
    return [(a.hiz, a.sure)]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="flows")
    p.add_argument("--veri", default="100", choices=["100", "25"])
    p.add_argument("--segment", default="saldiri", choices=list(SEGMENTLER))
    p.add_argument("--hiz", type=int, default=10000, help="kayıt/sn; 0 = olabildiğince hızlı")
    p.add_argument("--sure", type=float, default=None, help="sn (verilmezse veri bitene / --adet'e kadar)")
    p.add_argument("--kademe", default=None, help="hiz:sn,hiz:sn,... (ör. 5000:60,20000:60)")
    p.add_argument("--adet", type=int, default=None, help="tam bu kadar kayıt gönder (deterministik girdi)")
    p.add_argument("--dongu", action=argparse.BooleanOptionalAction, default=True,
                   help="veri biterse başa sar ve event_ms'i ileri kaydır")
    p.add_argument("--log", default=None, help="saniyelik gerçek hız CSV'si")
    p.add_argument("--dengeli", action="store_true",
                   help="kayıtları partition'lara sırayla (seq %% n) dağıt. Varsayılanda Kafka istemcisi anahtarsız "
                        "mesajları toplu (yapışkan) dağıtır, partition'lar 4 kata varan farkla dolar")
    a = p.parse_args()

    t_yukle = time.time()
    olay, govde = veri_yukle(a.veri, a.segment)
    n = len(govde)
    kaydirma = ((olay[-1] - olay[0]) // DAKIKA_MS + 60) * DAKIKA_MS   # tur başına +süre+1 saat, dakikaya hizalı
    print(f"[producer] {n:,} kayıt yüklendi ({time.time() - t_yukle:.1f} sn) | veri=%{a.veri} segment={a.segment}",
          file=sys.stderr)

    kademeler = kademe_coz(a)
    # Durma koşulu:
    #  --adet verilmişse tam o kadar kayıt (kademeler sırayla, son kademe adede ulaşana kadar sürer)
    #  hız>0 ve süre verilmiş kademe → hız×süre kayıt (producer yetişemezse süre uzar, girdi AYNI kalır)
    #  hız=0 ve süre verilmiş kademe → o kadar saniye olabildiğince hızlı
    #  hiçbiri yoksa → segment bir kez
    hedef_toplam = a.adet
    if hedef_toplam is None and not any(s for _, s in kademeler):
        hedef_toplam = n

    pr = Producer({"bootstrap.servers": a.bootstrap, "linger.ms": 5, "batch.size": 1_000_000,
                   "compression.type": "lz4", "acks": "1",
                   "queue.buffering.max.messages": 2_000_000, "queue.buffering.max.kbytes": 1_048_576})
    n_part = len(pr.list_topics(a.topic, timeout=10).topics[a.topic].partitions) if a.dengeli else 0
    log = open(a.log, "w") if a.log else None
    if log:
        log.write("t_sn,hedef_hiz,gonderilen,gercek_hiz\n")

    gonderilen, i, tur = 0, 0, 0
    bas = time.perf_counter()
    son_log_t, son_log_n = bas, 0
    produce = pr.produce

    def gonder(adet):
        nonlocal gonderilen, i, tur
        for _ in range(adet):
            if i == n:
                if not a.dongu:
                    return False
                i, tur = 0, tur + 1
            ms = time.time_ns() // 1_000_000
            deger = '{"seq":%d,"event_ms":%d,%s,"ingest_ms":%d}' % (
                gonderilen, olay[i] + tur * kaydirma, govde[i], ms)
            while True:
                try:
                    if n_part:
                        produce(a.topic, deger, partition=gonderilen % n_part)
                    else:
                        produce(a.topic, deger)
                    break
                except BufferError:
                    pr.poll(0.01)
            gonderilen += 1
            i += 1
        pr.poll(0)
        return True

    devam = True
    for k, (hiz, sure) in enumerate(kademeler):
        son_kademe = k == len(kademeler) - 1
        k_bas = time.perf_counter()
        k_gonderilen = gonderilen
        # Bu kademede gönderilecek kayıt sayısı (None = süre ya da toplam hedef belirler)
        k_adet = int(hiz * sure) if (hiz > 0 and sure and not (son_kademe and a.adet)) else None
        while devam:
            simdi = time.perf_counter()
            gecen = simdi - k_bas
            if hedef_toplam is not None and gonderilen >= hedef_toplam:
                devam = False
                break
            if k_adet is not None and gonderilen - k_gonderilen >= k_adet:
                break
            if k_adet is None and sure and gecen >= sure and not (son_kademe and a.adet):
                break
            if hiz > 0:
                eksik = k_gonderilen + int(gecen * hiz) + 1 - gonderilen
                if k_adet is not None:
                    eksik = min(eksik, k_gonderilen + k_adet - gonderilen)
            else:
                eksik = 5000
            if hedef_toplam is not None:
                eksik = min(eksik, hedef_toplam - gonderilen)
            if eksik > 0:
                devam = gonder(min(eksik, 20000))
            else:
                pr.poll(0)
                time.sleep(0.001)
            if log and simdi - son_log_t >= 1.0:
                log.write(f"{simdi - bas:.2f},{hiz},{gonderilen},{(gonderilen - son_log_n) / (simdi - son_log_t):.0f}\n")
                log.flush()
                son_log_t, son_log_n = simdi, gonderilen
        if not devam:
            break

    pr.flush(60)
    sure_top = time.perf_counter() - bas
    if log:
        log.close()
    ozet = {"gonderilen": gonderilen, "sure_sn": round(sure_top, 2),
            "ort_hiz": round(gonderilen / max(sure_top, 1e-9)), "tur": tur, "segment_kayit": n}
    print(json.dumps(ozet))


if __name__ == "__main__":
    main()
