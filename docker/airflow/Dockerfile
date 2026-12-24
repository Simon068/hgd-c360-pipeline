# Image Airflow cho pipeline HGD (De tuan 4). Build qua docker/docker-compose.yml (profile airflow).
# Debian 13 cua image Airflow khong con goi OpenJDK 17, Spark 3.5 chua ho tro Java 21:
# lay JRE 17 tu image Temurin de task Full Load chay duoc Spark trong container.
FROM eclipse-temurin:17.0.21_9-jre-noble AS jre

FROM apache/airflow:3.4.1-python3.11
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:$PATH

COPY requirements.txt /tmp/requirements.txt
# Ghim apache-airflow de pip khong tu nang / ha Airflow khi cai them goi
RUN pip install --no-cache-dir "apache-airflow==3.4.1" -r /tmp/requirements.txt
