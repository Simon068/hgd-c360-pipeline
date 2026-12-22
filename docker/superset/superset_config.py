# Cau hinh Superset ban gon: 1 container, metadata SQLite tren volume, khong Redis / Celery.
# Moi gia tri bi mat lay tu bien moi truong (docker/.env qua docker-compose), khong ghi o day.
import os
import sys

import oracledb

# Superset 6.1 dung SQLAlchemy 1.4: dialect Oracle cua ban nay goi module cx_Oracle
# (can cai Oracle Instant Client). python-oracledb la ban ke nhiem cua cx_Oracle, chay thin mode
# khong can client -> dang ky no duoi ten cx_Oracle (cach python-oracledb huong dan cho SQLAlchemy 1.4).
oracledb.version = "8.3.0"
sys.modules["cx_Oracle"] = oracledb

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# Metadata (dashboard, bieu do, user) luu SQLite trong volume superset-home
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"

# Khong cache ket qua truy van: moi lan dashboard lam moi deu doc so moi tu view.
# Can cho yeu cau "sau 1-2 phut BI cap nhat dung" (De muc 5); view chi mat ~0,2 giay.
DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
