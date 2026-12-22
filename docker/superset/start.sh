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

# Ket noi Oracle bang user chi doc BI_USER (chi SELECT duoc 5 view V_BI_*).
# "oracle" = ten container trong Docker network; dialect cx_Oracle tro sang python-oracledb (superset_config.py).
superset set-database-uri -d HGD_C360 \
    -u "oracle://${BI_USER}:${BI_PASSWORD}@oracle:1521/?service_name=${ORACLE_PDB}"

exec /usr/bin/run-server.sh
