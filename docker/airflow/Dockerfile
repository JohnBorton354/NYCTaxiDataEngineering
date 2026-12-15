FROM apache/airflow:2.9.3-python3.11

# PySpark needs a JVM even in client mode, since the driver runs inside this
# container. default-jdk-headless resolves to the right arch automatically
# via /usr/lib/jvm/default-java, unlike hardcoding an arch-specific path.
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jdk-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
