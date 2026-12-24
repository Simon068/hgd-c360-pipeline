# Superset bản gọn cho Dashboard BI (Đề Phần 3 mục 2). Thiết kế: docs/Basic_and_Detail_Design.md, Bước 7.1.
# Image chính thức không kèm driver DB nào -> cài thêm python-oracledb (thin mode, không cần Oracle Client).
# Cách cài theo tài liệu Superset (docker-builds): uv pip install vào /app/.venv.
FROM apache/superset:6.1.0

USER root
RUN . /app/.venv/bin/activate && uv pip install --no-cache-dir oracledb==26.2.0

# /app/pythonpath nằm trong PYTHONPATH của image -> superset_config.py được nạp tự động
COPY superset_config.py /app/pythonpath/superset_config.py
COPY --chmod=755 start.sh /app/docker/start.sh
# Dashboard đã export (YAML), start.sh nạp vào lần đầu trên volume mới
COPY dashboard /app/docker/dashboard_export

USER superset
CMD ["/app/docker/start.sh"]
