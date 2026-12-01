# Spark 3.5.10 (Scala 2.12, Java 17, Python 3.10) + connector Kafka cài sẵn,
# để spark-submit không phải tải --packages mỗi lần chạy.
FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

ARG SPARK_VERSION=3.5.10
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1
ARG MAVEN=https://repo1.maven.org/maven2

USER root

ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar /opt/spark/jars/

# pytest để chạy unit test cần SparkSession ngay trong cụm (make test-spark).
# Giữ cùng phiên bản với uv.lock.
ARG PYTEST_VERSION=9.2.0
RUN python3 -m pip install --no-cache-dir "pytest==${PYTEST_VERSION}"

USER spark
