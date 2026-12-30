# Shared Spark 3.4.0 image (master, worker, driver, Kafka producer).
# Replaces bitnami/spark:3.4.0, which can no longer be pulled.
FROM apache/spark:3.4.0-python3

USER root

# All Python packages pinned, including transitive dependencies (--no-deps).
RUN pip3 install --no-cache-dir --no-deps \
    numpy==1.23.5 \
    kafka-python==2.0.2 \
    pytest==8.3.5 \
    iniconfig==2.0.0 \
    packaging==24.2 \
    pluggy==1.5.0 \
    exceptiongroup==1.2.2 \
    tomli==2.2.1

# Kafka connector for Structured Streaming, baked in so spark-submit needs no --packages.
# Versions match spark-parent_2.12:3.4.0; SHA-1 values are the ones published on Maven Central.
RUN set -eu; cd /opt/spark/jars; B=https://repo1.maven.org/maven2; \
    for a in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.4.0/spark-sql-kafka-0-10_2.12-3.4.0.jar:124689b1b81a38ee9a1b81df0f25e8dc72c9c703 \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.4.0/spark-token-provider-kafka-0-10_2.12-3.4.0.jar:4df08b35303e43eff831d38d0e2a78ea392d6697 \
      org/apache/kafka/kafka-clients/3.3.2/kafka-clients-3.3.2.jar:be7a3c50a4026822671bdfe6b53e3987149f951f \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar:8970fd110c965f285ed4c6e40be7630c62db6f68 \
    ; do \
      path=${a%:*}; sum=${a##*:}; file=${path##*/}; \
      wget -nv -O "$file" "$B/$path"; \
      echo "$sum  $file" | sha1sum -c -; \
      chmod 644 "$file"; \
    done

# Hadoop client configuration (replication factor for files written by Spark jobs).
COPY conf/ /opt/spark/conf/

# Writable working directory for scripts that create relative local files.
RUN mkdir -p /tmp/work && chmod 1777 /tmp/work

ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip

# Build fails if the py4j path above or the numpy version is wrong.
RUN python3 -c "import numpy, pyspark.ml, py4j, kafka"

USER 185
