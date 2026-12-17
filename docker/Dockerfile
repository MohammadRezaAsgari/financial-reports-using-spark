FROM docker.arvancloud.ir/apache/spark:3.5.1-python3

USER root

# System deps for building some Python wheels (kept minimal)
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Project source
COPY src /app/src

# Default directories (mounted by docker-compose)
RUN mkdir -p /data/input /data/reference /checkpoints /data/output

ENV PYTHONPATH=/app

# Run as spark-submit style python entrypoint; jars/packages for S3A are added in step 3.
CMD ["python", "-m", "src.main"]
