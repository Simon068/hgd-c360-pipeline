# Superset ban gon cho Dashboard BI (De Phan 3 muc 2). Thiet ke: docs/Basic_and_Detail_Design.md, Buoc 7.1.
# Image chinh thuc khong kem driver DB nao -> cai them python-oracledb (thin mode, khong can Oracle Client).
# Cach cai theo tai lieu Superset (docker-builds): uv pip install vao /app/.venv.
FROM apache/superset:6.1.0

USER root
RUN . /app/.venv/bin/activate && uv pip install --no-cache-dir oracledb==26.2.0

# /app/pythonpath nam trong PYTHONPATH cua image -> superset_config.py duoc nap tu dong
COPY superset_config.py /app/pythonpath/superset_config.py
COPY --chmod=755 start.sh /app/docker/start.sh
# Dashboard da export (YAML), start.sh nap vao lan dau tren volume moi
COPY dashboard /app/docker/dashboard_export

USER superset
CMD ["/app/docker/start.sh"]
