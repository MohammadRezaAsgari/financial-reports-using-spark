FROM docker.arvancloud.ir/apache/spark:3.5.1-python3

USER root

ARG MINIO_VERSION=RELEASE.2023-12-23T07-19-11Z
RUN curl -fsSL -o /usr/local/bin/minio \
    "https://github.com/minio/minio/releases/download/${MINIO_VERSION}/minio.linux-amd64.${MINIO_VERSION}" \
    && chmod +x /usr/local/bin/minio

RUN mkdir -p /data

EXPOSE 9000 9001

ENTRYPOINT ["/usr/local/bin/minio"]
CMD ["server", "/data", "--console-address", ":9001"]
