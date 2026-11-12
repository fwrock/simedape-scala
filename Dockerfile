# Fast runtime packaging after building the sibling tslearn4j library and running
# `sbt test assembly`. For a complete source build use the platform-root
# infra/docker/simedape-scala.Dockerfile instead.
FROM eclipse-temurin:25-jre-jammy
# JEP 519 (product flag in JDK 25): 8-byte object headers, ~25% less heap for small objects
ENV JDK_JAVA_OPTIONS="-XX:+UseCompactObjectHeaders"
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /data
COPY target/scala-3.3.9/simedape.jar /app/simedape.jar
ENV SIMEDAPE_HTTP_PORT=5001 SIMEDAPE_STATE_DIR=/data/scala SIMEDAPE_AUTO_START=false OPENBLAS_NUM_THREADS=1
EXPOSE 5001
CMD ["sh", "-c", "exec java ${SIMEDAPE_SCALA_JAVA_OPTS:--Xmx4g} -jar /app/simedape.jar serve"]
