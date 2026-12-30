FROM apache/airflow:2.10.4-python3.11

ENV PYTHONPATH="/opt/airflow"

USER airflow

COPY --chown=airflow:root requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

RUN mkdir -p /opt/airflow/data/raw /opt/airflow/data/staged /opt/airflow/include /opt/airflow/sql

COPY --chown=airflow:root dags /opt/airflow/dags
COPY --chown=airflow:root include /opt/airflow/include
COPY --chown=airflow:root sql /opt/airflow/sql
