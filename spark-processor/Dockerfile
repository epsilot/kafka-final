FROM bitnamilegacy/spark:3.5.4

USER root

WORKDIR /app

COPY spark-processor.py /app/spark-processor.py

RUN mkdir -p /opt/spark/certs

CMD ["/opt/bitnami/spark/bin/spark-submit", \
     "--master", "spark://spark-master:7077", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4,org.apache.hadoop:hadoop-client:3.4.1", \
     "/app/spark-processor.py"]