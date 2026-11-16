# Image unique : Airflow + Spark (local mode) + Delta + Great Expectations + MLflow
FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && apt-get clean && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /data/lakehouse /data/models /data/quality /home/airflow/.ivy2 /opt/fraudguard \
 && chown -R airflow:root /data /home/airflow/.ivy2 /opt/fraudguard \
 && ln -s /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/fg-java
# lien symbolique : fonctionne sur amd64 (PC) comme sur arm64 (Mac M1/M2)
ENV JAVA_HOME=/usr/lib/jvm/fg-java

USER airflow
COPY docker/platform/requirements.txt /tmp/requirements.txt
# apache-airflow est ré-épinglé pour que pip ne le mette pas à jour
RUN pip install --no-cache-dir "apache-airflow==2.9.3" -r /tmp/requirements.txt
