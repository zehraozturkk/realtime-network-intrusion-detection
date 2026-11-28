"""
Alarm topic'ini dinler ve her alarm için gecikmeyi CSV'ye yazar.

  gecikme_ms = alarmın bu tüketiciye ulaştığı an − penceredeki son kaydın Kafka'ya giriş anı (max_ingest_ms)

Neden max_ingest_ms? Bir pencere alarmı, pencerenin son kaydı gelmeden üretilemez. Son kayıttan
alarma kadar geçen süre = watermark beklemesi + motorun işleme süresi + (exactly-once'ta) commit beklemesi.
İlk kayıttan ölçmek pencere uzunluğunu (simülasyon hızına bağlı) gecikmeye katardı.

--izolasyon read_committed  : Flink'in exactly-once işlemleri commit edilmeden alarm görünmez (gerçek tüketici)
--izolasyon read_uncommitted: alarm Kafka'ya yazıldığı an görünür (motorun saf işleme gecikmesi)
Spark at-least-once yazar (işlem yok), iki seviye aynı sonucu verir.

  python alert_monitor.py --topic alerts --cikti results/alerts_flink.csv
  python alert_monitor.py --topic alerts_spark --cikti results/alerts_spark.csv --bosta 30
"""
import argparse
import csv
import json
import signal
import sys
import time

from confluent_kafka import Consumer, KafkaError

ALANLAR = ["recv_ms", "kafka_ts_ms", "latency_ms", "kafka_latency_ms", "alert_type", "src_ip", "dst_ip",
           "window_start", "window_start_ms", "value", "n_flows", "attack_share", "portscan_share",
           "dos_share", "max_ingest_ms", "max_seq", "engine", "partition", "offset"]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="alerts")
    p.add_argument("--cikti", default="results/alerts.csv")
    p.add_argument("--izolasyon", default="read_committed", choices=["read_committed", "read_uncommitted"])
    p.add_argument("--bas", default="earliest", choices=["earliest", "latest"])
    p.add_argument("--bosta", type=float, default=0, help="bu kadar sn alarm gelmezse çık (0 = sonsuz)")
    p.add_argument("--sessiz", action="store_true")
    a = p.parse_args()

    c = Consumer({"bootstrap.servers": a.bootstrap, "group.id": f"monitor-{a.topic}-{a.izolasyon}-{time.time_ns()}",
                  "auto.offset.reset": a.bas, "enable.auto.commit": False, "isolation.level": a.izolasyon,
                  "fetch.wait.max.ms": 10})
    c.subscribe([a.topic])
    f = open(a.cikti, "w", newline="")
    w = csv.DictWriter(f, fieldnames=ALANLAR, extrasaction="ignore")
    w.writeheader()

    dur = {"x": False}
    signal.signal(signal.SIGTERM, lambda *_: dur.update(x=True))
    signal.signal(signal.SIGINT, lambda *_: dur.update(x=True))

    adet, son_alarm = 0, time.time()
    try:
        while not dur["x"]:
            m = c.poll(0.05)
            if m is None:
                if a.bosta and adet and time.time() - son_alarm > a.bosta:
                    break
                continue
            if m.error():
                if m.error().code() != KafkaError._PARTITION_EOF:
                    print("[monitor] hata:", m.error(), file=sys.stderr)
                continue
            recv = time.time_ns() // 1_000_000
            try:
                r = json.loads(m.value())
            except ValueError:
                continue
            ts_tip, ts = m.timestamp()
            r.update(recv_ms=recv, kafka_ts_ms=ts if ts_tip else None, partition=m.partition(), offset=m.offset())
            if r.get("max_ingest_ms"):
                r["latency_ms"] = recv - int(r["max_ingest_ms"])
                if ts_tip and ts and ts > 1e12 and abs(ts - recv) < 3.6e6:   # Kafka zaman damgası duvar saatiyse
                    r["kafka_latency_ms"] = ts - int(r["max_ingest_ms"])
            w.writerow(r)
            adet += 1
            son_alarm = time.time()
            if adet % 20 == 0:
                f.flush()
            if not a.sessiz:
                print(f"[{r.get('engine')}] {r.get('alert_type'):9} {r.get('src_ip'):>15} → {str(r.get('dst_ip')):>15} "
                      f"{r.get('window_start')} değer={r.get('value')} pay={float(r.get('attack_share') or 0):.2f} "
                      f"gecikme={r.get('latency_ms')} ms")
    finally:
        f.close()
        c.close()
        print(json.dumps({"alarm": adet, "cikti": a.cikti}))


if __name__ == "__main__":
    main()
