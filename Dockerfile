FROM python:3.11.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/workspace/src SPARK_LOCAL_IP=127.0.0.1
WORKDIR /workspace
COPY requirements-lakehouse.txt requirements-lock.txt /opt/
RUN pip install --no-cache-dir -c /opt/requirements-lock.txt -r /opt/requirements-lakehouse.txt && pip check
ENTRYPOINT ["python", "-m", "lakehouse.cli"]
