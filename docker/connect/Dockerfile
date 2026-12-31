# Image Kafka Connect: Debezium 3.7.1 + bộ chuyển giá trị ThayGiaTriTrong.java. Build qua docker/docker-compose.yml.
# Biên dịch bằng chính các thư viện có trong image Debezium nên không phải tải thêm gói.
FROM quay.io/debezium/connect:3.7.1.Final AS debezium

FROM eclipse-temurin:17.0.21_9-jdk-noble AS build
COPY --from=debezium /kafka/libs/ /lib_connect/
COPY --from=debezium /kafka/connect/debezium-connector-oracle/ /lib_debezium/
COPY ThayGiaTriTrong.java /src/
RUN javac --release 17 -encoding UTF-8 -cp "/lib_connect/*:/lib_debezium/*" -d /out /src/ThayGiaTriTrong.java \
    && jar cf /thay-gia-tri-trong.jar -C /out .

FROM quay.io/debezium/connect:3.7.1.Final
COPY --from=build /thay-gia-tri-trong.jar /kafka/connect/debezium-connector-oracle/
