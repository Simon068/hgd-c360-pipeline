"""Dang ky / xem trang thai connector Kafka Connect (De P1 muc 3, L266-269).

Cau hinh connector nam o docker/connect/<ten>.json; mat khau viet dang "${env:...}",
worker Connect tu doc tu bien moi truong (xem docker-compose.yml), khong nam trong file.

    python -m jobs.cdc_connectors apply vss-source      # tao moi hoac cap nhat (PUT, chay lai duoc)
    python -m jobs.cdc_connectors status                # trang thai moi connector va task
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

import requests
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
CONF_DIR = ROOT / "docker" / "connect"
load_dotenv(ROOT / "docker" / ".env")
URL = os.environ["CONNECT_URL"]          # dia chi REST cua Kafka Connect, tu docker/.env


def apply(name):
    """PUT /connectors/<ten>/config: chua co thi tao, co roi thi cap nhat."""
    spec = json.loads((CONF_DIR / f"{name}.json").read_text(encoding="utf-8"))
    r = requests.put(f"{URL}/connectors/{spec['name']}/config", json=spec["config"], timeout=60)
    if r.status_code >= 400:
        raise SystemExit(f"Loi {r.status_code}: {r.text}")
    print(f"{spec['name']}: {'tao moi' if r.status_code == 201 else 'cap nhat'}")
    return wait_running(spec["name"])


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
    ap.add_argument("action", choices=["apply", "status"])
    ap.add_argument("name", nargs="?", help="ten file trong docker/connect (khong .json)")
    args = ap.parse_args()
    if args.action == "apply":
        if not args.name:
            raise SystemExit("Can ten connector, vd: apply vss-source")
        sys.exit(0 if apply(args.name) else 1)
    status()


if __name__ == "__main__":
    main()
