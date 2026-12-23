#!/bin/bash
# Khoi dong Superset: tao / nang cap metadata, tao admin, khai bao ket noi Oracle, roi chay web server.
# Chay lai nhieu lan van an toan: cac buoc deu tao-neu-chua-co hoac cap-nhat.
set -e

superset db upgrade

# Admin da ton tai thi lenh bao loi va thoat; bo qua de lan khoi dong sau khong dung lai.
superset fab create-admin \
    --username "$SUPERSET_ADMIN_USER" --password "$SUPERSET_ADMIN_PASSWORD" \
    --firstname Admin --lastname BI --email admin@localhost || true

superset init

# Nap dashboard da export (docker/superset/dashboard/: 1 dashboard, 13 chart, 5 dataset, 1 ket noi DB)
# CHI 1 LAN tren moi volume (danh dau bang file .dashboard_imported): khoi dong lai khong ghi de
# nhung chinh sua tren giao dien.
# File export trong repo bi Superset che mat khau (XXXXXXXXXX), ma lenh import doi mat khau that
# cho ket noi DB moi -> dong goi 1 ban tam trong container, thay dong sqlalchemy_uri bang URI tu
# bien moi truong, import xong xoa ngay. Repo khong chua mat khau.
DAU=/app/superset_home/.dashboard_imported
if [ ! -f "$DAU" ]; then
    # import loi thi set -e dung script; trap van xoa ban tam co mat khau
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
            # json.dumps -> chuoi YAML trong ngoac kep, chi an toan voi ky tu dac biet cua YAML.
            # URI khong ma hoa URL (giong dong set-database-uri ben duoi): BI_PASSWORD khong duoc
            # chua ky tu dac biet cua URL (@ : / % # ?), neu co thi ket noi sai va Superset khong len
            text = re.sub(r"(?m)^sqlalchemy_uri: .*$", lambda m: "sqlalchemy_uri: " + json.dumps(uri), text)
        z.writestr("dashboard_export/" + p.relative_to(src).as_posix(), text)
PY
    superset import-dashboards -p /tmp/dashboard.zip -u "$SUPERSET_ADMIN_USER"
    rm -f /tmp/dashboard.zip
    touch "$DAU"
fi

# Ket noi Oracle bang user chi doc BI_USER (chi SELECT duoc 5 view V_BI_*).
# "oracle" = ten container trong Docker network; dialect cx_Oracle tro sang python-oracledb (superset_config.py).
superset set-database-uri -d HGD_C360 \
    -u "oracle://${BI_USER}:${BI_PASSWORD}@oracle:1521/?service_name=${ORACLE_PDB}"

exec /usr/bin/run-server.sh
