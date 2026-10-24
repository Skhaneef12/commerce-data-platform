# Runtime image for pipeline jobs and the streaming service: Python 3.11 + Java 17 + this package.
# bookworm pinned: it still ships openjdk-17 (Spark 3.5's supported Java).
FROM python:3.11-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

ENV TZ=UTC \
    PYTHONUNBUFFERED=1 \
    PYSPARK_PYTHON=python3 \
    SPARK_IVY_DIR=/opt/ivy

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir . && mkdir -p /opt/ivy /lake && chmod 777 /opt/ivy /lake

ENTRYPOINT ["commerce-job"]
