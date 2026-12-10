# Build the Java Flink job JAR
FROM maven:3.9-eclipse-temurin-11 AS java-builder

WORKDIR /app

COPY java/pom.xml .
COPY java/src ./src

RUN mvn clean package -DskipTests

# Flink 1.18 image with Python (PyFlink) and the Kafka connector pre-installed.
FROM flink:1.18.1-scala_2.12-java11

# Python 3 + PyFlink (version must match the Flink version above)
RUN apt-get update -y && \
    apt-get install -y --no-install-recommends python3 python3-pip python3-dev && \
    rm -rf /var/lib/apt/lists/* && \
    ln -sf /usr/bin/python3 /usr/bin/python
#RUN pip3 install --no-cache-dir apache-flink==1.18.1
# Install compiler and JDK headers needed by PyFlink
RUN apt-get update -y && \
    apt-get install -y --no-install-recommends \
        build-essential openjdk-11-jdk-headless && \
    JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")" && \
    test -f "$JAVA_HOME/include/jni.h" && \
    export JAVA_HOME && \
    pip3 install --no-cache-dir apache-flink==1.18.1 && \
    apt-get purge -y --auto-remove \
        build-essential openjdk-11-jdk-headless && \
    rm -rf /var/lib/apt/lists/*

# Kafka connector for Flink 1.18 (SQL/Table API "fat" jar; works for DataStream API too)
ADD https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar /opt/flink/lib/
RUN chmod 644 /opt/flink/lib/flink-sql-connector-kafka-3.1.0-1.18.jar

# Copy the compiled JAR into the Flink image
COPY --from=java-builder \
         /app/target/airquality-0.1.jar \
         /opt/flink/usrlib/airquality-0.1.jar

# Disable per-record output logging during Docker benchmarks
RUN for config in /opt/flink/conf/log4j-console.properties /opt/flink/conf/log4j.properties; do \
        if [ -f "$config" ]; then \
            printf '\n%s\n' \
                'logger.readingStats.name = pm25report.ReadingStatsSink' \
                'logger.readingStats.level = OFF' \
                'logger.readingChanges.name = pm25report.ReadingChangeSink' \
                'logger.readingChanges.level = OFF' \
                'logger.readingAnomalies.name = pm25report.ReadingAnomalySink' \
                'logger.readingAnomalies.level = OFF' >> "$config"; \
        fi; \
    done

WORKDIR /opt/flink
