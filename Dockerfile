# syntax=docker/dockerfile:1.7
# One Dockerfile for every microservice:  docker build --build-arg SERVICE=executor -t iar/executor .
# SERVICE is the folder under services/, MODULE the Python package inside it.

ARG PYTHON_VERSION=3.12

# ---------------------------------------------------------------- deps: shared library
FROM python:${PYTHON_VERSION}-slim AS deps
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1 PYTHONDONTWRITEBYTECODE=1
RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH
WORKDIR /build
COPY constraints.txt ./
COPY libs/common ./libs/common
# Optional extra CA (corporate TLS-intercepting proxies): pass it as a BuildKit secret, e.g.
#   docker build --secret id=extra_ca,src=/path/ca.pem ...   or EXTRA_CA_CERT=/path/ca.pem make build
RUN --mount=type=secret,id=extra_ca,required=false \
    if [ -s /run/secrets/extra_ca ]; then export PIP_CERT=/run/secrets/extra_ca; fi; \
    pip install -c constraints.txt ./libs/common

# ---------------------------------------------------------------- builder: per-service extras
FROM deps AS builder
ARG SERVICE
COPY services/${SERVICE}/requirements.txt ./requirements.txt
RUN --mount=type=secret,id=extra_ca,required=false \
    if [ -s /run/secrets/extra_ca ]; then export PIP_CERT=/run/secrets/extra_ca; fi; \
    pip install -c constraints.txt -r requirements.txt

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
COPY --from=builder /opt/venv /opt/venv
WORKDIR /app
COPY services/${SERVICE}/${MODULE} ./${MODULE}
COPY data ./data
COPY db ./db
USER 10001
EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=5 \
  CMD python -c "import os,urllib.request;urllib.request.urlopen(f'http://127.0.0.1:{os.environ[\"PORT\"]}/healthz',timeout=2)"
CMD ["sh", "-c", "exec uvicorn ${APP_MODULE} --host 0.0.0.0 --port ${PORT} --workers ${WEB_CONCURRENCY} --no-access-log --proxy-headers"]
