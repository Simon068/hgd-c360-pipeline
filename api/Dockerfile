# Image REST API C360 (Đề Phần 3 mục 3). Build qua docker/docker-compose.yml (profile api),
# context = thư mục api/ nên image chỉ chứa code API, không chứa generator / jobs / dữ liệu.
FROM python:3.11-slim

# Cùng phiên bản với requirements.txt ở gốc repo
RUN pip install --no-cache-dir fastapi==0.168.1 uvicorn==0.57.0 oracledb==26.2.0 python-dotenv==1.2.4

WORKDIR /app
COPY . /app/api
USER nobody
EXPOSE 8000
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
