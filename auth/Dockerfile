FROM python:3.12-slim

WORKDIR /mono
COPY api api/
COPY core core/
COPY infra infra/
COPY auth auth/
COPY models models/
COPY repo repo/
COPY schemas schemas/
COPY services services/

WORKDIR /mono/auth
RUN pip install --no-cache-dir poetry==1.7.1

COPY auth/pyproject.toml auth/poetry.lock ./

RUN poetry config virtualenvs.create false \
    && poetry install --no-interaction --no-ansi --no-root

RUN useradd -m -u 1002 authuser && chown -R authuser:authuser /mono/auth
USER authuser

EXPOSE 8002