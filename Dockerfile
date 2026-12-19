FROM python:3.12-slim-bookworm AS python-base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

FROM python-base AS producer
COPY requirements-producer.txt .
RUN pip install --no-cache-dir -r requirements-producer.txt
COPY traffic/ traffic/
CMD ["python", "-m", "traffic.producer"]

FROM eclipse-temurin:17-jre-jammy AS java

FROM python-base AS pipeline
ENV JAVA_HOME=/opt/java/openjdk PYTHONPATH=/app
COPY --from=java /opt/java/openjdk /opt/java/openjdk
COPY requirements-pipeline.txt .
RUN pip install --no-cache-dir -r requirements-pipeline.txt
COPY docker/ivysettings.xml /tmp/ivysettings.xml
RUN printf 'print("Spark packages resolved")\n' > /tmp/resolve.py \
    && SPARK_LOCAL_IP=127.0.0.1 spark-submit \
       --conf spark.jars.ivy=/tmp/traffic-ivy \
       --conf spark.jars.ivySettings=/tmp/ivysettings.xml \
       --packages io.delta:delta-spark_2.13:4.0.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
       /tmp/resolve.py \
    && mkdir /opt/spark-connectors \
    && cp /tmp/traffic-ivy/jars/*.jar /opt/spark-connectors/ \
    && rm -rf /tmp/traffic-ivy /tmp/resolve.py /tmp/ivysettings.xml
COPY traffic/ traffic/
ENTRYPOINT ["/app/traffic/spark-submit.sh"]
CMD ["/app/traffic/pipeline.py"]

FROM python-base AS dashboard
ENV PYTHONPATH=/app
COPY requirements-dashboard.txt .
RUN pip install --no-cache-dir -r requirements-dashboard.txt
COPY traffic/ traffic/
COPY dashboard/ dashboard/
COPY .streamlit/ .streamlit/
CMD ["streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0"]
