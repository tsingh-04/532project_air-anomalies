# Flink 1.18 image with Python (PyFlink) and the Kafka connector pre-installed.
FROM flink:1.18.1-scala_2.12-java11

# Python 3 + PyFlink (version must match the Flink version above)
RUN apt-get update -y && \
    apt-get install -y --no-install-recommends python3 python3-pip python3-dev && \
    rm -rf /var/lib/apt/lists/* && \
    ln -sf /usr/bin/python3 /usr/bin/python
# On ARM (e.g. Apple Silicon) pip has no prebuilt wheel for PyFlink's `pemja` dependency and
# compiles it, which needs a C compiler and the JDK headers (the base image only has a JRE).
# Install them just for this step, then remove them. On x86 this works the same way.
RUN apt-get update -y && \
    apt-get install -y --no-install-recommends build-essential openjdk-11-jdk-headless && \
    JAVA_HOME=$(dirname $(dirname $(readlink -f $(command -v javac)))) \
        pip3 install --no-cache-dir apache-flink==1.18.1 && \
    apt-get purge -y --auto-remove build-essential openjdk-11-jdk-headless && \
    rm -rf /var/lib/apt/lists/*

# Kafka connector for Flink 1.18 (SQL/Table API "fat" jar; works for DataStream API too)
ADD https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar /opt/flink/lib/
RUN chmod 644 /opt/flink/lib/flink-sql-connector-kafka-3.1.0-1.18.jar

WORKDIR /opt/flink
