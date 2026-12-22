"""Cau hinh API, doc tu bien moi truong.

Chay local: nap docker/.env (cung file voi docker compose).
Chay container: compose truyen bien vao; image khong co file .env (load_dotenv khong thay file thi bo qua).
"""
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / "docker" / ".env")

API_USER = os.environ["API_USER"]
API_PASSWORD = os.environ["API_PASSWORD"]
# container: API_DSN = oracle:1521/<PDB> (ten service trong Docker network); local: ORACLE_DSN (localhost)
DSN = os.environ.get("API_DSN") or os.environ["ORACLE_DSN"]

# API 4: chi tra ban ghi co SYNC_DATE <= SYSDATE - do tre an toan (vi du cua De: 120 giay)
DO_TRE_GIAY = int(os.environ.get("API_DO_TRE_GIAY", "120"))
# API 2: toi da 1.000 ma / lan (De)
LO_TOI_DA = 1000
# API 3 / API 4: so dong toi da moi lan tra ve, chan 1 yeu cau keo qua nhieu dong (De muc 5: khong OOM)
TIM_KIEM_TOI_DA = 100
TRANG_TOI_DA = 1000
# So ket noi Oracle toi da cua pool (may RAM thap)
POOL_MAX = 4
