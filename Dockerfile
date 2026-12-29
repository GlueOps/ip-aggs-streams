# Build: docker build -t <registry>/ip-agg-streams:<tag> .
FROM maven:3.10-eclipse-temurin-21@sha256:f730a52ec8fe6a7d1de467e7e06f5dc002691ef6c631ef6b7fb166f56b6e1ba2 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src src
RUN mvn -q -B -DskipTests package

# glibc base (not alpine): snappy-java and RocksDB ship glibc native libraries.
FROM eclipse-temurin:21-jre@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b
RUN useradd --system --uid 10001 app && mkdir /state && chown app /state
WORKDIR /app
COPY --from=build /src/target/ip-agg-streams-*.jar app.jar
USER 10001
# Heap at half the container limit: RocksDB (block cache + memtables, see BoundedRocksDbConfig) and snappy live
# off-heap.
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=50 -XX:+ExitOnOutOfMemoryError" \
    KAFKA_STATE_DIR=/state
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
