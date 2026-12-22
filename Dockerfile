ARG AIRFLOW_VERSION=3.4.0

FROM python:3.15-slim-bookworm AS dbt
ARG INCLUDE_AWS=0
COPY requirements-dbt.txt requirements-dbt-aws.txt /tmp/
# The Athena adapter is only needed by the AWS lakehouse profile.
RUN python -m venv /opt/dbt \
    && /opt/dbt/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt \
    && if [ "$INCLUDE_AWS" = "1" ]; then /opt/dbt/bin/pip install --no-cache-dir -r /tmp/requirements-dbt-aws.txt; fi

FROM python:3.15-slim-bookworm AS charts
COPY requirements-charts.txt /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements-charts.txt
ENV DO_NOT_TRACK=1
WORKDIR /opt/project
USER 50000:0
ENTRYPOINT ["dct"]

FROM python:3.15-slim-bookworm AS pipeline
COPY --from=dbt /opt/dbt /opt/dbt
ENV DBT_EXECUTABLE=/opt/dbt/bin/dbt
WORKDIR /opt/project
ARG INCLUDE_AWS=0
COPY requirements.txt requirements-aws.txt ./
RUN pip install --no-cache-dir -r requirements.txt \
    && if [ "$INCLUDE_AWS" = "1" ]; then pip install --no-cache-dir -r requirements-aws.txt; fi \
    && mkdir -p data && chown 50000:0 data
COPY customer_pipeline.py .
COPY pipeline/ ./pipeline/
USER 50000:0
ENTRYPOINT ["python", "customer_pipeline.py"]

FROM apache/airflow:${AIRFLOW_VERSION}-python3.12 AS airflow
ARG AIRFLOW_VERSION
COPY --from=dbt /opt/dbt /opt/dbt
ENV DBT_EXECUTABLE=/opt/dbt/bin/dbt
USER root
RUN mkdir -p /opt/project/data /opt/charts && chown airflow:root /opt/project/data /opt/charts
USER airflow
WORKDIR /opt/project
ARG INCLUDE_AWS=0
COPY --chown=airflow:root requirements.txt requirements-aws.txt requirements-charts.txt ./
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r requirements.txt \
    && if [ "$INCLUDE_AWS" = "1" ]; then pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r requirements-aws.txt; fi \
    && pip check
# dbt Charts renders the lakehouse quality boards locally; it has its own environment and sends no telemetry.
RUN if [ "$INCLUDE_AWS" = "1" ]; then python -m venv /opt/charts \
    && /opt/charts/bin/pip install --no-cache-dir -r requirements-charts.txt; fi
ENV DCT_EXECUTABLE=/opt/charts/bin/dct DO_NOT_TRACK=1
COPY --chown=airflow:root pipeline/ ./pipeline/
COPY --chown=airflow:root dags/ /opt/project/dags/
ENV PYTHONPATH=/opt/project \
    AIRFLOW__CORE__DAGS_FOLDER=/opt/project/dags \
    AIRFLOW__CORE__LOAD_EXAMPLES=False
