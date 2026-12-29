FROM eclipse-temurin:17-jre-jammy AS java

FROM python:3.12-slim
COPY --from=java /opt/java/openjdk /opt/java
ENV JAVA_HOME=/opt/java PATH=/opt/tools/bin:/opt/java/bin:/usr/local/bin:/usr/bin:/bin

ARG AIRFLOW_VERSION=3.1.5
ARG OPENLINEAGE_VERSION=1.41.0
ARG POSTGRES_JDBC_VERSION=42.7.8

# Airflow runs on the system Python. The pipeline's own tools live in /opt/tools,
# because dbt and Airflow pin conflicting libraries.
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" apache-airflow-providers-openlineage \
      apache-airflow-providers-standard psycopg2-binary asyncpg \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt"
RUN python -m venv /opt/tools && /opt/tools/bin/pip install --no-cache-dir \
      dbt-core==1.10.15 dbt-postgres==1.9.1 "openlineage-dbt==${OPENLINEAGE_VERSION}" \
      pyspark==4.0.1 psycopg2-binary==2.9.11 requests==2.32.5 PyYAML==6.0.3
RUN python - <<PY
import urllib.request as u
base = "https://repo1.maven.org/maven2"
jars = {
    "openlineage-spark.jar": f"{base}/io/openlineage/openlineage-spark_2.13/${OPENLINEAGE_VERSION}/openlineage-spark_2.13-${OPENLINEAGE_VERSION}.jar",
    "postgresql.jar": f"{base}/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar",
}
import os
os.makedirs("/opt/jars")
for name, url in jars.items():
    u.urlretrieve(url, f"/opt/jars/{name}")
PY

WORKDIR /lab
ENV PYTHONPATH=/lab PYTHONUNBUFFERED=1
