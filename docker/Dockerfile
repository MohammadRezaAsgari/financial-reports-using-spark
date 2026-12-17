FROM docker.arvancloud.ir/apache/spark:3.5.1-python3

USER root
WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY src /app/src
RUN mkdir -p /data/input /data/reference /checkpoints /data/output

ENV PYTHONPATH=/app:/opt/spark/python:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.7-src.zip

CMD ["python3", "-m", "src.main"]
