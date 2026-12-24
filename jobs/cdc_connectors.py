"""Dang ky / dieu khien connector Kafka Connect (De Phan 1 muc 3).

Cau hinh connector nam o docker/connect/<ten>.json; mat khau viet dang "${env:...}",
worker Connect tu doc tu bien moi truong (xem docker-compose.yml), khong nam trong file.

    python -m jobs.cdc_connectors apply vss-source      # tao moi hoac cap nhat (PUT, chay lai duoc)
    python -m jobs.cdc_connectors status                # trang thai moi connector va task
    python -m jobs.cdc_connectors stop mirror-sink      # dung, giu cau hinh va vi tri da doc
    python -m jobs.cdc_connectors reset-offsets vss-source   # xoa vi tri da doc (phai dang dung)
    python -m jobs.cdc_connectors skip-to-end mirror-sink    # Sink bo qua su kien cu (phai dang dung)
    python -m jobs.cdc_connectors resume vss-source     # chay lai
DAG c360_khoi_tao dung cac ham nay de noi Source -> Full Load -> Sink (docs, Buoc 4 va Buoc 8).
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

import requests
from confluent_kafka import Consumer, TopicPartition
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
CONF_DIR = ROOT / "docker" / "connect"
load_dotenv(ROOT / "docker" / ".env")
URL = os.environ["CONNECT_URL"]


def _check(r):
    if r.status_code >= 400:
        raise RuntimeError(f"Loi {r.status_code}: {r.text}")
    return r


def _spec(name):
    return json.loads((CONF_DIR / f"{name}.json").read_text(encoding="utf-8"))


def apply(name):
    """PUT /connectors/<ten>/config: chua co thi tao, co roi thi cap nhat."""
    spec = _spec(name)
    r = _check(requests.put(f"{URL}/connectors/{spec['name']}/config", json=spec["config"], timeout=60))
    print(f"{spec['name']}: {'tao moi' if r.status_code == 201 else 'cap nhat'}")
    return wait_running(spec["name"])


def exists(name):
    r = requests.get(f"{URL}/connectors/{name}", timeout=30)
    if r.status_code == 404:
        return False
    _check(r)
    return True


def state(name):
    return _check(requests.get(f"{URL}/connectors/{name}/status", timeout=30)).json()["connector"]["state"]


def stop(name, timeout=120):
    """Dung connector, giu cau hinh va vi tri da doc. Chua co thi tao moi o trang thai STOPPED:
    vi tri doc cua connector cung ten da xoa van con trong Kafka, phai xu ly truoc khi cho chay."""
    if exists(name):
        _check(requests.put(f"{URL}/connectors/{name}/stop", timeout=60))
    else:
        _check(requests.post(f"{URL}/connectors", json={**_spec(name), "initial_state": "STOPPED"}, timeout=60))
        print(f"{name}: tao moi o trang thai STOPPED")
    deadline = time.time() + timeout
    while time.time() < deadline:
        if state(name) == "STOPPED":
            print(f"{name}: STOPPED")
            return True
        time.sleep(3)
    print(f"{name}: chua STOPPED sau {timeout}s")
    return False


def resume(name):
    _check(requests.put(f"{URL}/connectors/{name}/resume", timeout=60))
    return wait_running(name)


def reset_offsets(name):
    """Xoa vi tri da doc. Source bat lai se chup lai (snapshot no_data) tu SCN hien tai."""
    _check(requests.delete(f"{URL}/connectors/{name}/offsets", timeout=60))
    print(f"{name}: da xoa offset")
    return True


def skip_to_end(name):
    """Dua vi tri doc cua Sink (dang dung) toi cuoi topic.

    Goi sau khi Source da dung: moi su kien trong topic luc nay xay ra truoc SCN S cua lan
    Source doc lai, ban chup Full Load (X >= S) da chua ket qua cua chung. Neu de Sink doc
    tiep, cac su kien cu nay se ghi de len Mirror vua Full Load.
    """
    topics = _spec(name)["config"]["topics"].split(",")
    c = Consumer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "group.id": "hgd-cdc-connectors",
                  "enable.auto.commit": False})
    try:
        offsets = []
        for topic in topics:
            meta = c.list_topics(topic, timeout=30).topics[topic]
            if meta.error:
                continue
            for p in meta.partitions:
                end = c.get_watermark_offsets(TopicPartition(topic, p), timeout=30)[1]
                offsets.append({"partition": {"kafka_topic": topic, "kafka_partition": p},
                                "offset": {"kafka_offset": end}})
    finally:
        c.close()
    if offsets:
        _check(requests.patch(f"{URL}/connectors/{name}/offsets", json={"offsets": offsets}, timeout=60))
    vi_tri = [(o["partition"]["kafka_topic"], o["offset"]["kafka_offset"]) for o in offsets]
    print(f"{name}: doc tiep tu cuoi topic {vi_tri}")
    return True


def wait_snapshot(name, timeout=300):
    """Cho Source luu offset dau tien, tra ve SCN S: Source doc redo tu S tro di.

    Voi snapshot no_data, offset co snapshot_scn ngay sau khi chup cau truc bang, con
    snapshot_completed = false cho den thay doi dau tien o nguon; khong can cho co do.
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        for o in requests.get(f"{URL}/connectors/{name}/offsets", timeout=30).json().get("offsets", []):
            if o["offset"].get("snapshot_scn"):
                print(f"{name}: S = {o['offset']['snapshot_scn']}")
                return int(o["offset"]["snapshot_scn"])
        time.sleep(10)
    raise RuntimeError(f"{name}: chua co offset sau {timeout}s")


def wait_running(name, timeout=120):
    """Cho connector va moi task RUNNING; FAILED thi in loi va tra ve False."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = requests.get(f"{URL}/connectors/{name}/status", timeout=30)
        if r.ok:
            st = r.json()
            states = [st["connector"]["state"]] + [t["state"] for t in st["tasks"]]
            if "FAILED" in states:
                for t in st["tasks"]:
                    if t["state"] == "FAILED":
                        print(t.get("trace", "")[:2000])
                return False
            if st["tasks"] and all(s == "RUNNING" for s in states):
                print(f"{name}: RUNNING ({len(st['tasks'])} task)")
                return True
        time.sleep(3)
    print(f"{name}: chua RUNNING sau {timeout}s")
    return False


def status():
    for name in requests.get(f"{URL}/connectors", timeout=30).json():
        st = requests.get(f"{URL}/connectors/{name}/status", timeout=30).json()
        tasks = ", ".join(f"task {t['id']}={t['state']}" for t in st["tasks"])
        print(f"{name}: {st['connector']['state']} | {tasks}")


def main():
    ap = argparse.ArgumentParser(description="Quan ly connector Kafka Connect")
    ap.add_argument("action", choices=["apply", "status", "stop", "resume", "reset-offsets", "skip-to-end"])
    ap.add_argument("name", nargs="?", help="ten connector (= ten file trong docker/connect, khong .json)")
    args = ap.parse_args()
    if args.action == "status":
        status()
        return
    if not args.name:
        raise SystemExit(f"Can ten connector, vd: {args.action} vss-source")
    actions = {"apply": apply, "stop": stop, "resume": resume,
               "reset-offsets": reset_offsets, "skip-to-end": skip_to_end}
    try:
        ok = actions[args.action](args.name)
    except RuntimeError as e:
        raise SystemExit(str(e))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
