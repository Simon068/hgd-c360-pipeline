# Image REST API C360 (De Phan 3 muc 3). Build qua docker/docker-compose.yml (profile api),
# context = thu muc api/ -> image chi chua code API, khong chua generator / jobs / du lieu.
FROM python:3.11-slim

# Cung phien ban voi requirements.txt o goc repo
RUN pip install --no-cache-dir fastapi==0.168.1 uvicorn==0.57.0 oracledb==26.2.0 python-dotenv==1.2.4

WORKDIR /app
COPY . /app/api
# Khong chay bang root
USER nobody
EXPOSE 8000
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
