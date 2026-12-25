#!/bin/bash
# Khởi động Superset: tạo / nâng cấp metadata, tạo admin, khai báo kết nối Oracle, rồi chạy web server.
# Chạy lại nhiều lần vẫn an toàn: các bước đều tạo-nếu-chưa-có hoặc cập-nhật.
set -e

superset db upgrade
superset init

# Tạo admin nếu chưa có. Viết bằng Python, mật khẩu đọc từ biến môi trường: không đưa mật khẩu
# lên dòng lệnh (lệnh superset fab create-admin --password ...), vì tham số dòng lệnh xem được
# bằng ps trong container. Chạy sau superset init để vai trò Admin đã có.
python - <<'PY'
import os
from superset.app import create_app
with create_app().app_context():
    from superset import security_manager as sm
    ten = os.environ["SUPERSET_ADMIN_USER"]
    if sm.find_user(username=ten) is None:
        u = sm.add_user(ten, "Admin", "BI", "admin@localhost", sm.find_role("Admin"),
                        password=os.environ["SUPERSET_ADMIN_PASSWORD"])
        if not u:
            raise SystemExit("Khong tao duoc user admin")
PY

# Nạp dashboard đã export (docker/superset/dashboard/), chỉ 1 lần trên mỗi volume (đánh dấu bằng
# file .dashboard_imported): khởi động lại không ghi đè những chỉnh sửa trên giao diện.
# File export trong repo bị Superset che mật khẩu (XXXXXXXXXX), mà lệnh import đòi mật khẩu thật
# cho kết nối DB mới -> đóng gói 1 bản tạm trong container, thay dòng sqlalchemy_uri bằng URI từ
# biến môi trường, import xong xóa ngay. Repo không chứa mật khẩu.
DAU=/app/superset_home/.dashboard_imported
if [ ! -f "$DAU" ]; then
    # import lỗi thì set -e dừng script; trap vẫn xóa bản tạm có mật khẩu
    trap 'rm -f /tmp/dashboard.zip' EXIT
    python - <<'PY'
import json, os, pathlib, re, zipfile
src = pathlib.Path("/app/docker/dashboard_export")
uri = (f"oracle://{os.environ['BI_USER']}:{os.environ['BI_PASSWORD']}"
       f"@oracle:1521/?service_name={os.environ['ORACLE_PDB']}")
with zipfile.ZipFile("/tmp/dashboard.zip", "w") as z:
    for p in sorted(src.rglob("*")):
        if not p.is_file():
            continue
        text = p.read_text(encoding="utf-8")
        if p.parent.name == "databases":
            # json.dumps -> chuỗi YAML trong ngoặc kép, chỉ an toàn với ký tự đặc biệt của YAML.
            # URI không mã hóa URL (giống bước đặt URI ở cuối file): BI_PASSWORD không được
            # chứa ký tự đặc biệt của URL (@ : / % # ?), nếu có thì kết nối sai và Superset không lên
            text = re.sub(r"(?m)^sqlalchemy_uri: .*$", lambda m: "sqlalchemy_uri: " + json.dumps(uri), text)
        z.writestr("dashboard_export/" + p.relative_to(src).as_posix(), text)
PY
    superset import-dashboards -p /tmp/dashboard.zip -u "$SUPERSET_ADMIN_USER"
    rm -f /tmp/dashboard.zip
    touch "$DAU"
fi

# Kết nối Oracle bằng user chỉ đọc BI_USER (chỉ SELECT được 9 view V_BI_*), đặt lại mỗi lần khởi động
# để khớp mật khẩu trong docker/.env. Gọi đúng hàm mà lệnh superset set-database-uri dùng, nhưng
# trong Python để mật khẩu không nằm trên dòng lệnh (cùng lý do như bước tạo admin).
# "oracle" = tên container trong Docker network; dialect cx_Oracle trỏ sang python-oracledb (superset_config.py).
python - <<'PY'
import os
from superset.app import create_app
with create_app().app_context():
    from superset import db
    from superset.utils.database import get_or_create_db
    get_or_create_db("HGD_C360", f"oracle://{os.environ['BI_USER']}:{os.environ['BI_PASSWORD']}"
                                 f"@oracle:1521/?service_name={os.environ['ORACLE_PDB']}")
    db.session.commit()
PY

exec /usr/bin/run-server.sh
