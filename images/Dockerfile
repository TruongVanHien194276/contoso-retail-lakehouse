# Dựng bốn image dùng chung Spark và Python 3.10
# spark chạy master/worker, airflow chạy điều phối và Spark driver
# jupyter chạy notebook, tools chạy fetch và producer
# Driver và executor cần cùng phiên bản Python để trao đổi dữ liệu

# Giai đoạn 1 — Image Spark
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu AS spark

USER root
ENV SPARK_HOME=/opt/spark

# Giữ phiên bản của bộ lớp
# Delta 3.2.x đi với Spark 3.5, Iceberg dùng JAR khớp Spark 3.5 và Scala 2.12
# Kafka connector và các JAR phụ thuộc phải khớp phiên bản
ARG DELTA_VERSION=3.2.1
ARG ICEBERG_VERSION=1.7.2
ARG SPARK_VERSION=3.5.3
ARG SCALA_BINARY=2.12
ARG KAFKA_CLIENTS=3.4.1
ARG COMMONS_POOL2=2.11.1

# Đặt JAR sẵn trong SPARK_HOME/jars để job không phải tải qua --packages
# Airflow và Jupyter dùng chung thư mục này
RUN set -eux; \
    cd "$SPARK_HOME/jars"; \
    MVN=https://repo1.maven.org/maven2; \
    curl -fSL "$MVN/io/delta/delta-spark_${SCALA_BINARY}/${DELTA_VERSION}/delta-spark_${SCALA_BINARY}-${DELTA_VERSION}.jar" \
         -o "delta-spark_${SCALA_BINARY}-${DELTA_VERSION}.jar"; \
    curl -fSL "$MVN/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar" \
         -o "delta-storage-${DELTA_VERSION}.jar"; \
    curl -fSL "$MVN/org/apache/iceberg/iceberg-spark-runtime-3.5_${SCALA_BINARY}/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_${SCALA_BINARY}-${ICEBERG_VERSION}.jar" \
         -o "iceberg-spark-runtime-3.5_${SCALA_BINARY}-${ICEBERG_VERSION}.jar"; \
    curl -fSL "$MVN/org/apache/spark/spark-sql-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar" \
         -o "spark-sql-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar"; \
    curl -fSL "$MVN/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar" \
         -o "spark-token-provider-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar"; \
    curl -fSL "$MVN/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS}/kafka-clients-${KAFKA_CLIENTS}.jar" \
         -o "kafka-clients-${KAFKA_CLIENTS}.jar"; \
    curl -fSL "$MVN/org/apache/commons/commons-pool2/${COMMONS_POOL2}/commons-pool2-${COMMONS_POOL2}.jar" \
         -o "commons-pool2-${COMMONS_POOL2}.jar"

# Cài thư viện cần trên executor
# Cài delta-spark với --no-deps để dùng PySpark có sẵn trong image
RUN pip install --no-cache-dir pandas==2.2.3 pyarrow==17.0.0 PyYAML==6.0.2 \
    && pip install --no-cache-dir --no-deps delta-spark==${DELTA_VERSION} \
    && ! pip show pyspark

COPY spark-defaults.conf $SPARK_HOME/conf/spark-defaults.conf
ENV PYTHONPATH=$SPARK_HOME/python:$SPARK_HOME/python/lib/py4j-0.10.9.7-src.zip
ENV PATH=$SPARK_HOME/bin:$PATH

# Giai đoạn 2 — JupyterLab dùng cùng Python với executor
FROM spark AS jupyter

ARG GX_VERSION=1.24.1
# Great Expectations kiểm dữ liệu, matplotlib vẽ biểu đồ Gold
RUN pip install --no-cache-dir jupyterlab==4.2.5 matplotlib==3.9.2 great_expectations==${GX_VERSION} \
    && ! pip show pyspark

# Tắt gửi thống kê GX để máy không mạng tránh chờ hết thời gian
ENV GX_ANALYTICS_ENABLED=false
COPY jupyter-spark-defaults.conf $SPARK_HOME/conf/spark-defaults.conf
WORKDIR /home/work

# Giai đoạn 3 — Image Airflow chạy cả Spark driver
FROM apache/airflow:3.3.2-python3.10 AS airflow

USER root

# Chép Spark, JAR và Java 17 từ image Spark để đồng bộ driver/executor
COPY --from=spark /opt/spark /opt/spark
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV SPARK_HOME=/opt/spark
ENV PATH=/opt/spark/bin:$PATH
COPY airflow-spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# Tạo /opt/jobs-venv riêng cho thư viện Spark job
# Airflow có bộ thư viện riêng, tách môi trường để tránh xung đột
# spark-submit tự thêm PySpark vào đường dẫn của driver
ARG GX_VERSION=1.24.1
ARG DELTA_VERSION=3.2.1
RUN python -m venv /opt/jobs-venv \
    && /opt/jobs-venv/bin/pip install --no-cache-dir \
        great_expectations==${GX_VERSION} \
        pandas==2.2.3 \
        pyarrow==17.0.0 \
        PyYAML==6.0.2 \
    && /opt/jobs-venv/bin/pip install --no-cache-dir --no-deps delta-spark==${DELTA_VERSION} \
    && ! /opt/jobs-venv/bin/pip show pyspark
ENV GX_ANALYTICS_ENABLED=false

USER airflow

# Ghim Airflow và cài Spark provider theo constraint của đúng phiên bản
ARG AIRFLOW_VERSION=3.3.2
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" apache-airflow-providers-apache-spark \
        --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.10.txt"

# Giai đoạn 4 — Công cụ tải nguồn và phát Kafka
FROM python:3.10-slim AS tools

# unzip giải nén BTS, p7zip-full giải nén Contoso
RUN apt-get update \
    && apt-get install -y --no-install-recommends unzip p7zip-full \
    && rm -rf /var/lib/apt/lists/*

# pyarrow đọc CSV/Parquet, pyreadr đọc file R, confluent-kafka gửi Kafka
RUN pip install --no-cache-dir \
        pyarrow==17.0.0 \
        pandas==2.2.3 \
        pyreadr==0.5.2 \
        confluent-kafka==2.15.1

WORKDIR /work
