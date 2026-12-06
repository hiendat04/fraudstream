# One image for every step of the training pipeline. It carries the training
# package plus a Spark that can read the Iceberg lakehouse, because the first
# step pulls features out of Feast before anything can be trained.
#
# Build from the repository root:
#   docker build -f k8s/Dockerfile.ml -t fraudstream-ml:dev .
FROM python:3.12-slim

RUN apt-get update \
    && apt-get install --yes --no-install-recommends default-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PYTHONPATH=/opt/fraudstream/ml/src
ENV FEAST_REPO_PATH=/opt/fraudstream/feature_store/feature_repo

# XGBoost pulls in about 300 MB of NVIDIA GPU libraries; training runs on CPU, so they're
# removed in the same step and never reach a layer.
RUN pip install --no-cache-dir \
    "feast[spark,postgres,redis]==0.66.0" \
    "pyspark==4.1.2" \
    "xgboost>=2.1,<4" \
    "scikit-learn>=1.5,<2" \
    "pandas>=2.2,<3" \
    "joblib>=1.4,<2" \
    "kubeflow>=0.1" \
    "mlflow==3.16.0" \
    && pip freeze | grep -i '^nvidia-' | cut -d= -f1 | xargs -r pip uninstall --yes

# The Spark jars, fetched at build time: a fresh pod has an empty Ivy cache and would
# otherwise download them from Maven on every run.
RUN python -c "\
from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]').appName('jar-prefetch') \
    .config('spark.jars.packages', 'org.apache.hadoop:hadoop-aws:3.4.1,org.postgresql:postgresql:42.7.4,org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0') \
    .getOrCreate().stop()"

COPY ml/src /opt/fraudstream/ml/src
COPY feature_store/feature_repo /opt/fraudstream/feature_store/feature_repo

# Feast reads these; in the cluster the stores answer to their Compose service names.
ENV POSTGRES_HOST=postgres
ENV POSTGRES_PORT=5432
ENV POSTGRES_DB=fraudstream
ENV REDIS_HOST=redis
ENV REDIS_PORT=6379
ENV MINIO_ENDPOINT=http://minio:9000
ENV FRAUDSTREAM_WAREHOUSE_URI=s3a://fraudstream/warehouse
ENV FEAST_SPARK_MASTER=local[4]
# Spark's default 1g heap is far below the 4Gi the retrieve pod requests.
ENV SPARK_DRIVER_MEMORY=3g

WORKDIR /opt/fraudstream
