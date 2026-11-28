FROM python:3.12-slim

RUN apt-get update && apt-get install -y postgresql-client

WORKDIR /mono
COPY airflow airflow/
COPY core core/
COPY models models/

COPY services services/
COPY repo repo/
COPY notification notification/
COPY infra infra/

WORKDIR /mono/airflow

RUN pip install --no-cache-dir --timeout 120 --retries 10 -i https://pypi.org/simple poetry

COPY airflow/pyproject.toml airflow/poetry.lock* ./

RUN poetry config virtualenvs.create false \
    && poetry install --no-interaction --no-ansi --no-root

ENV AIRFLOW_HOME=/mono/airflow
ENV PYTHONPATH=/mono