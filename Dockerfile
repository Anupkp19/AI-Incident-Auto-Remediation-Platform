# syntax=docker/dockerfile:1.7
# One Dockerfile for every microservice:  docker build --build-arg SERVICE=executor --build-arg MODULE=executor -t iar/executor .
# SERVICE is the folder under services/, MODULE the Python package inside it.
#
# Dependencies are managed with uv (workspace + uv.lock) and every package is a Poetry project, so
# `uv sync --no-editable` builds wheels for the shared library and the service with poetry-core and
# installs them, with every third-party version pinned by uv.lock. No pip is used anywhere.

ARG PYTHON_VERSION=3.12
# Astral's official uv image (also published as ghcr.io/astral-sh/uv:<version>).
ARG UV_IMAGE=astral/uv:0.11.32

FROM ${UV_IMAGE} AS uv

# ---------------------------------------------------------------- builder
FROM python:${PYTHON_VERSION}-slim AS builder
ARG SERVICE
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PYTHON=/usr/local/bin/python3
WORKDIR /src

# 1) Third-party dependencies only. This layer is rebuilt only when the lock or a pyproject changes.
COPY pyproject.toml uv.lock ./
COPY libs/common/pyproject.toml libs/common/
COPY services/ingestion/pyproject.toml services/ingestion/
COPY services/orchestrator/pyproject.toml services/orchestrator/
COPY services/executor/pyproject.toml services/executor/
COPY services/critic/pyproject.toml services/critic/
COPY services/tools/pyproject.toml services/tools/
COPY services/ticketing/pyproject.toml services/ticketing/
COPY services/iar-chat/pyproject.toml services/iar-chat/
COPY services/actuator/pyproject.toml services/actuator/
# Optional extra CA (corporate TLS-intercepting proxies): pass it as a BuildKit secret, e.g.
#   docker build --secret id=extra_ca,src=/path/ca.pem ...   or   make build EXTRA_CA_CERT=/path/ca.pem
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=secret,id=extra_ca,required=false \
    if [ -s /run/secrets/extra_ca ]; then export SSL_CERT_FILE=/run/secrets/extra_ca; fi; \
    PACKAGE="iar-${SERVICE#iar-}"; \
    uv sync --frozen --no-dev --package "$PACKAGE" --no-install-workspace

# 2) Build the wheels of the shared library and the service (poetry-core) and install them.
COPY libs/common libs/common
COPY services/${SERVICE} services/${SERVICE}
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=secret,id=extra_ca,required=false \
    if [ -s /run/secrets/extra_ca ]; then export SSL_CERT_FILE=/run/secrets/extra_ca; fi; \
    PACKAGE="iar-${SERVICE#iar-}"; \
    uv sync --frozen --no-dev --package "$PACKAGE" --no-editable

# ---------------------------------------------------------------- runtime
FROM python:${PYTHON_VERSION}-slim AS runtime
ARG SERVICE
ARG MODULE
ARG VERSION=1.0.0
LABEL org.opencontainers.image.title="iar-${SERVICE}" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.description="AI Incident Auto-Remediation Platform - ${SERVICE} service"
ENV PATH=/opt/venv/bin:$PATH PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    SERVICE_NAME=${SERVICE} APP_MODULE=${MODULE}.main:app PORT=8000 WEB_CONCURRENCY=1 \
    IAR_DATA_DIR=/app/data
RUN groupadd --system --gid 10001 iar && useradd --system --uid 10001 --gid iar --no-create-home iar
# The virtualenv holds the service and iar-common as installed wheels; no source tree is copied.
COPY --from=builder /opt/venv /opt/venv
WORKDIR /app
COPY data ./data
COPY db ./db
USER 10001
EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=5 \
  CMD python -c "import os,urllib.request;urllib.request.urlopen(f'http://127.0.0.1:{os.environ[\"PORT\"]}/healthz',timeout=2)"
CMD ["sh", "-c", "exec uvicorn ${APP_MODULE} --host 0.0.0.0 --port ${PORT} --workers ${WEB_CONCURRENCY} --no-access-log --proxy-headers"]
