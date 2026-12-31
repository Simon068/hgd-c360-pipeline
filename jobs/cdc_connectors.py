"""Đăng ký / điều khiển connector Kafka Connect (Đề Phần 1 mục 3).

Cấu hình connector nằm ở docker/connect/<ten>.json; mật khẩu viết dạng "${env:...}",
worker Connect tự đọc từ biến môi trường (xem docker-compose.yml), không nằm trong file.

    python -m jobs.cdc_connectors apply vss-source      # tạo mới hoặc cập nhật (PUT, chạy lại được)
    python -m jobs.cdc_connectors status                # trạng thái mọi connector và task
    python -m jobs.cdc_connectors stop mirror-sink      # dừng, giữ cấu hình và vị trí đã đọc
    python -m jobs.cdc_connectors reset-offsets vss-source   # xóa vị trí đã đọc (phải đang dừng)
    python -m jobs.cdc_connectors skip-to-end mirror-sink    # Sink bỏ qua sự kiện cũ (phải đang dừng)
    python -m jobs.cdc_connectors resume vss-source     # chạy lại
DAG c360_khoi_tao dùng các hàm này để nối Source -> Full Load -> Sink (docs, Bước 4 và Bước 8).
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

import requests
from confluent_kafka import Consumer, KafkaError, TopicPartition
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


def put_config(name):
    """PUT /connectors/<ten>/config: chưa có thì tạo, có rồi thì cập nhật. Connector đang dừng vẫn dừng."""
    spec = _spec(name)
    r = _check(requests.put(f"{URL}/connectors/{spec['name']}/config", json=spec["config"], timeout=60))
    print(f"{spec['name']}: {'tao moi' if r.status_code == 201 else 'cap nhat'}")


def apply(name):
    put_config(name)
    return wait_running(name)


def exists(name):
    r = requests.get(f"{URL}/connectors/{name}", timeout=30)
    if r.status_code == 404:
        return False
    _check(r)
    return True


def state(name):
    """Trạng thái connector, chỉ trả RUNNING khi mọi task cũng RUNNING: task hỏng thì dữ liệu đã đứng dù
    connector vẫn báo RUNNING. 404 (chưa tạo, hoặc vừa tạo mà Kafka Connect chưa ghi trạng thái)
    trả về CHUA_CO_TRANG_THAI để nơi gọi tự quyết định chờ tiếp hay dừng."""
    r = requests.get(f"{URL}/connectors/{name}/status", timeout=30)
    if r.status_code == 404:
        return "CHUA_CO_TRANG_THAI"
    st = _check(r).json()
    tasks = sorted({t["state"] for t in st["tasks"]})
    if st["connector"]["state"] == "RUNNING" and tasks != ["RUNNING"]:
        return f"RUNNING nhung task {'/'.join(tasks) or 'chua co'}"
    return st["connector"]["state"]


def stop(name, timeout=180):
    """Dừng connector, giữ cấu hình và vị trí đã đọc. Chưa có thì tạo mới ở trạng thái STOPPED:
    vị trí đọc của connector cùng tên đã xóa vẫn còn trong Kafka, phải xử lý trước khi cho chạy.
    Connector đầu tiên trên môi trường mới mất khoảng 2 phút mới có trạng thái (đo 28/12)."""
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
    """Xóa vị trí đã đọc. Source bật lại sẽ chụp lại (snapshot no_data) từ SCN hiện tại."""
    _check(requests.delete(f"{URL}/connectors/{name}/offsets", timeout=60))
    print(f"{name}: da xoa offset")
    return True


def _cuoi_topic(c, topics):
    offsets = []
    for topic in topics:
        meta = c.list_topics(topic, timeout=30).topics[topic]
        if meta.error:
            if meta.error.code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                continue    # môi trường mới, Source chưa gửi sự kiện nào
            raise RuntimeError(f"{topic}: khong doc duoc vi tri cuoi topic ({meta.error})")
        for p in meta.partitions:
            end = c.get_watermark_offsets(TopicPartition(topic, p), timeout=30)[1]
            offsets.append({"partition": {"kafka_topic": topic, "kafka_partition": p},
                            "offset": {"kafka_offset": end}})
    return offsets


def skip_to_end(name, dung_yen=10, timeout=300):
    """Đưa vị trí đọc của Sink (đang dừng) tới cuối topic.

    Gọi sau khi Source đã dừng: mọi sự kiện trong topic lúc này xảy ra trước SCN S của lần
    Source đọc lại, bản chụp Full Load (X >= S) đã chứa kết quả của chúng. Nếu để Sink đọc
    tiếp, các sự kiện cũ này sẽ ghi đè lên Mirror vừa Full Load.

    Kafka Connect báo STOPPED khi Source còn đang gửi nốt (chỉ đợi task 5 giây rồi bỏ mặc): lấy vị trí
    khi topic không dài thêm trong dung_yen giây.
    """
    topics = _spec(name)["config"]["topics"].split(",")
    c = Consumer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "group.id": "hgd-cdc-connectors",
                  "enable.auto.commit": False})
    try:
        deadline = time.time() + timeout
        truoc, offsets = None, _cuoi_topic(c, topics)
        while offsets != truoc:
            if time.time() > deadline:
                raise RuntimeError(f"{name}: topic van dai them sau {timeout}s, Source chua dung han")
            time.sleep(dung_yen)
            truoc, offsets = offsets, _cuoi_topic(c, topics)
    finally:
        c.close()
    if offsets:
        _check(requests.patch(f"{URL}/connectors/{name}/offsets", json={"offsets": offsets}, timeout=60))
    vi_tri = [(o["partition"]["kafka_topic"], o["offset"]["kafka_offset"]) for o in offsets]
    print(f"{name}: doc tiep tu cuoi topic {vi_tri}")
    return True


def wait_snapshot(name, timeout=300):
    """Chờ Source chụp xong cấu trúc bảng, trả về SCN S: Source đọc redo từ S trở đi.

    Phải chờ offset hết khóa "snapshot" (snapshot_completed = false). Source dừng khi offset còn ở
    trạng thái này thì lúc bật lại Debezium coi như snapshot dở, chụp lại từ SCN hiện tại và bỏ qua mọi
    thay đổi trong lúc dừng mà vẫn báo RUNNING. Nguồn chưa có thay đổi nào thì offset chỉ thoát
    trạng thái này nhờ heartbeat.interval.ms trong vss-source.json.
    Giao dịch mở trước S, COMMIT sau S: vss-source.json đặt
    internal.log.mining.transaction.snapshot.boundary.mode = all (mặc định skip bỏ phần ghi trước S),
    Source đọc giao dịch đó từ đầu (offset có snapshot_pending_tx); S vẫn là snapshot_scn.
    """
    deadline = time.time() + timeout
    while time.time() < deadline:
        for o in requests.get(f"{URL}/connectors/{name}/offsets", timeout=30).json().get("offsets", []):
            if o["offset"].get("snapshot_scn") and "snapshot" not in o["offset"]:
                print(f"{name}: S = {o['offset']['snapshot_scn']}")
                return int(o["offset"]["snapshot_scn"])
        time.sleep(10)
    raise RuntimeError(f"{name}: chua co offset hoac snapshot chua xong sau {timeout}s")


def wait_running(name, timeout=120):
    """Chờ connector và mọi task RUNNING; FAILED thì in lỗi và trả về False."""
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
