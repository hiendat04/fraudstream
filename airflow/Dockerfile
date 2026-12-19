FROM apache/airflow:3.3.0-python3.12

USER root
# libgomp1: LightGBM, which NannyML imports, needs the OpenMP runtime.
RUN apt-get update \
    && apt-get install --yes --no-install-recommends default-jre-headless libgomp1 \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Spark's temp space; the spark-temp volume mounted here inherits this owner.
RUN install -d -o airflow -g root -m 775 /opt/spark-temp

ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow
RUN pip install --no-cache-dir \
    "apache-airflow==3.3.0" \
    "apache-airflow-providers-hashicorp==4.8.3" \
    "pyspark==4.1.2" \
    "feast[spark,postgres,redis]==0.66.0" \
    "prometheus-client==0.24.1" \
    "onnxruntime==1.31.0" \
    "tokenizers==0.23.3"

# Upgrade XGBoost to v3, bypassing FLAML's unused estimator dependency constraint.
ENV NML_DISABLE_USAGE_LOGGING=1
RUN pip install --no-cache-dir "apache-airflow==3.3.0" "nannyml==0.13.1" "statsmodels==0.14.6" \
    && pip install --no-cache-dir "apache-airflow==3.3.0" "xgboost==3.4.1" "mlflow-skinny==3.16.0" \
    && pip freeze | grep -i '^nvidia-' | cut -d= -f1 | xargs -r pip uninstall --yes

# DataHub's SDK pins its own dependencies, so it gets a virtualenv of its own.
RUN python -m venv /home/airflow/datahub \
    && /home/airflow/datahub/bin/pip install --no-cache-dir "acryl-datahub==1.6.0" "pyyaml==6.0.3"

# Cache the pinned embedding model separately from application code.
ENV FRAUDSTREAM_EMBEDDING_DIR=/opt/airflow/models/bge-base-en-v1.5
COPY rag/src/fraudstream_rag/embedding.py /opt/airflow/embedding.py
RUN python /opt/airflow/embedding.py "$FRAUDSTREAM_EMBEDDING_DIR" --check \
    && rm /opt/airflow/embedding.py
