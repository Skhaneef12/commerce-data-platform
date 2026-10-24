# Airflow + Java 17 + the pipeline package, so BashOperator tasks can run `commerce-job ...`
# (Spark runs in local mode inside the task; on Azure the same jobs run on Databricks).
FROM apache/airflow:2.10.2-python3.11

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /opt/ivy /lake && chmod 777 /opt/ivy /lake

USER airflow
ENV TZ=UTC PYSPARK_PYTHON=python3 SPARK_IVY_DIR=/opt/ivy
COPY --chown=airflow:root pyproject.toml README.md /opt/commerce/
COPY --chown=airflow:root src /opt/commerce/src
RUN pip install --no-cache-dir /opt/commerce
