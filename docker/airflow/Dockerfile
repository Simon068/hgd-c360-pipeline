# Image Airflow cho pipeline HGD (Đề tuần 4). Build qua docker/docker-compose.yml (profile airflow).
# Debian 13 của image Airflow không còn gói OpenJDK 17, Spark 3.5 chưa hỗ trợ Java 21:
# lấy JRE 17 từ image Temurin để task Full Load chạy được Spark trong container.
FROM eclipse-temurin:17.0.21_9-jre-noble AS jre

FROM apache/airflow:3.4.1-python3.11
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:$PATH

COPY requirements.txt /tmp/requirements.txt
# Ghim apache-airflow để pip không tự nâng / hạ Airflow khi cài thêm gói
RUN pip install --no-cache-dir "apache-airflow==3.4.1" -r /tmp/requirements.txt
