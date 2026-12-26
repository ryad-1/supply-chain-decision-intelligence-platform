FROM quay.io/jupyter/pyspark-notebook:spark-4.0.0

USER root

RUN /opt/conda/bin/python -m pip install --no-cache-dir \
    great-expectations==1.25.0 \
    mlflow==3.17.1

USER ${NB_UID}