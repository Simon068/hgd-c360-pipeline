"""Cấu hình API, đọc từ biến môi trường.

Chạy local: nạp docker/.env (cùng file với docker compose).
Chạy container: compose truyền biến vào; image không có file .env (load_dotenv không thấy file thì bỏ qua).
"""
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / "docker" / ".env")

API_USER = os.environ["API_USER"]
API_PASSWORD = os.environ["API_PASSWORD"]
# container: API_DSN = oracle:1521/<PDB> (tên service trong Docker network); local: ORACLE_DSN (localhost)
DSN = os.environ.get("API_DSN") or os.environ["ORACLE_DSN"]

# API 4: chỉ trả bản ghi có SYNC_DATE <= SYSDATE - độ trễ an toàn (ví dụ của Đề: 120 giây)
DO_TRE_GIAY = int(os.environ.get("API_DO_TRE_GIAY", "120"))
# API 2: tối đa 1.000 mã / lần (Đề)
LO_TOI_DA = 1000
MA_DAI_TOI_DA = 50
# API 3 / API 4: số dòng tối đa mỗi lần trả về, chặn 1 yêu cầu kéo quá nhiều dòng (Đề mục 5: không OOM)
TIM_KIEM_TOI_DA = 100
TRANG_TOI_DA = 1000
# Số kết nối Oracle tối đa của pool (máy RAM thấp)
POOL_MAX = 4
