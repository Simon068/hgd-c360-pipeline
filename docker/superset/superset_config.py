# Cấu hình Superset bản gọn: 1 container, metadata SQLite trên volume, không Redis / Celery.
# Mọi giá trị bí mật lấy từ biến môi trường (docker/.env qua docker-compose), không ghi ở đây.
import os
import sys

import oracledb

# Superset 6.1 dùng SQLAlchemy 1.4: dialect Oracle của bản này gọi module cx_Oracle
# (cần cài Oracle Instant Client). python-oracledb là bản kế nhiệm của cx_Oracle, chạy thin mode
# không cần client -> đăng ký nó dưới tên cx_Oracle (cách python-oracledb hướng dẫn cho SQLAlchemy 1.4).
oracledb.version = "8.3.0"
sys.modules["cx_Oracle"] = oracledb

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# Metadata (dashboard, biểu đồ, user) lưu SQLite trong volume superset-home
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"

# Không cache kết quả truy vấn: mỗi lần dashboard làm mới đều đọc số mới từ view.
# Cần cho yêu cầu "sau 1-2 phút BI cập nhật đúng" (Đề mục 5); view chỉ mất ~0,2 giây.
DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
