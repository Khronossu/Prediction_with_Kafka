FROM bitnami/spark:3.5.1

USER root

# Install Python dependencies
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Download PostgreSQL JDBC driver
RUN curl -fsSL \
    https://jdbc.postgresql.org/download/postgresql-42.7.3.jar \
    -o /opt/bitnami/spark/jars/postgresql-42.7.3.jar

# Copy Spark job files
COPY jobs/ /opt/spark-jobs/

WORKDIR /opt/spark-jobs

CMD ["spark-submit", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1", \
     "--master", "local[*]", \
     "streaming_job.py"]
