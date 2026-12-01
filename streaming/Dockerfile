FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install --no-install-recommends -y openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyspark==3.5.8 kafka-python==2.2.15
COPY ivysettings.xml /opt/ivysettings.xml
RUN printf 'from pyspark.sql import SparkSession\nSparkSession.builder.getOrCreate().stop()\n' > /tmp/warm_spark.py \
    && spark-submit --master 'local[2]' --conf spark.jars.ivySettings=/opt/ivysettings.xml \
       --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,io.delta:delta-spark_2.12:3.3.2 /tmp/warm_spark.py
WORKDIR /app
