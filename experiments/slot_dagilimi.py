"""
Flink slotlarının TaskManager'lara nasıl dağıldığını ölçer (iddia: p ≤ 4'te iş tek TaskManager'a sığar).

Her paralellik için ML job'ı (detect_ml.sql) birkaç kez başlatılır; görevler RUNNING olunca Flink'in REST API'sinden
(arayüzdeki Task Managers sayfasının kaynağı) okunur:
  /taskmanagers                          → her TaskManager'ın toplam ve boş slot sayısı
  /jobs/<id>/vertices/<v>/taskmanagers   → her operatörün alt görevlerinin hangi TaskManager'da çalıştığı
Sonuç: results/flink_slot_dagilimi.json

  python experiments/slot_dagilimi.py [--tekrar 3] [--paralellik 2 4 8]
"""
import argparse
import collections
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ortak  # noqa: E402
from ortak import PROJE, log, rest  # noqa: E402


def tm_adlari():
    """TaskManager id → container adı (ör. proje-taskmanager-1)."""
    adlar = {}
    for tm in rest("/taskmanagers")["taskmanagers"]:
        # path: pekko.tcp://flink@<host>:<port>/user/rpc/taskmanager_0 ; host = container'ın IP'si
        ip = tm["path"].split("@")[1].split(":")[0]
        cikti = ortak.kabuk(["docker", "ps", "-q", "--filter", "name=taskmanager"], sessiz=True).split()
        for cid in cikti:
            bilgi = ortak.kabuk(["docker", "inspect", "-f",
                                 "{{.Name}} {{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", cid],
                                sessiz=True).split()
            if ip in bilgi[1:]:
                adlar[tm["id"]] = bilgi[0].lstrip("/")
        adlar.setdefault(tm["id"], ip)
    return adlar


def olc(p, tekrar_no):
    ortak.hepsini_iptal()
    kosu_id = f"slot-p{p}-t{tekrar_no}"
    jid = ortak.flink_job_gonder(kosu_id, p, 5, sql_dosya="detect_ml.sql")
    time.sleep(2)
    adlar = tm_adlari()
    slotlar = {adlar[tm["id"]]: {"toplam_slot": tm["slotsNumber"], "dolu_slot": tm["slotsNumber"] - tm["freeSlots"]}
               for tm in rest("/taskmanagers")["taskmanagers"]}
    gorevler = {}
    for v in ortak.job_detay(jid)["vertices"]:
        sayim = collections.Counter()
        for tm in rest(f"/jobs/{jid}/vertices/{v['id']}/taskmanagers")["taskmanagers"]:
            sayim[adlar.get(tm["taskmanager-id"], tm["taskmanager-id"])] += sum(tm["status-counts"].values())
        gorevler[v["name"][:80]] = dict(sayim)
    ortak.job_iptal(jid)
    sonuc = {"paralellik": p, "tekrar": tekrar_no, "jid": jid, "slotlar": slotlar, "alt_gorevler": gorevler}
    dolu = {tm: s["dolu_slot"] for tm, s in sorted(slotlar.items())}
    log(f"p={p} tekrar {tekrar_no}: dolu slot {dolu}")
    return sonuc


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--tekrar", type=int, default=3)
    a.add_argument("--paralellik", type=int, nargs="+", default=[2, 4, 8])
    a = a.parse_args()
    ortak.flink_kume_hazirla()
    sonuclar = [olc(p, t) for p in a.paralellik for t in range(1, a.tekrar + 1)]
    yol = os.path.join(PROJE, "results", "flink_slot_dagilimi.json")
    json.dump({"olcum_zamani": time.strftime("%Y-%m-%d %H:%M:%S"), "olcumler": sonuclar},
              open(yol, "w"), indent=1, ensure_ascii=False)
    print("Kaydedildi:", os.path.relpath(yol, PROJE))


if __name__ == "__main__":
    main()
