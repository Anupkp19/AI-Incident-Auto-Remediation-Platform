#!/usr/bin/env bash
# Runs once when the codespace (or local dev container) is created.
# Docker and Docker Compose come from the docker-in-docker feature in devcontainer.json.
# This script installs Poetry (and uv if it is missing), then builds the project's virtualenv from uv.lock with Python 3.12
# (uv uses the image's Python 3.12 if there is one, and downloads it otherwise).
set -euo pipefail

UV_VERSION="0.11.32"
POETRY_VERSION="2.4.3"
PYTHON_VERSION="3.12"
export PATH="$HOME/.local/bin:$PATH"

# uv is part of the dev container image (.devcontainer/Dockerfile); install it only if it is missing.
if ! command -v uv >/dev/null 2>&1; then
  echo ">> installing uv $UV_VERSION"
  curl -LsSf "https://astral.sh/uv/$UV_VERSION/install.sh" | sh
fi
echo ">> $(uv --version)"

if ! command -v make >/dev/null 2>&1; then
  echo ">> installing make"
  sudo apt-get update -qq && sudo apt-get install -y -qq make
fi

echo ">> installing Poetry $POETRY_VERSION (for make poetry-check)"
uv tool install --quiet --force --python "$PYTHON_VERSION" "poetry==$POETRY_VERSION"

echo ">> creating .venv from uv.lock (Python $PYTHON_VERSION)"
uv sync --all-packages --frozen --python "$PYTHON_VERSION"

if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
  echo ">> $(docker --version), $(docker compose version)"
else
  echo "!! Docker or Docker Compose is missing in this container, so 'make demo' cannot run."
  echo "!! If the codespace opened in a recovery container, rebuild it (see the README, 'Run on GitHub Codespaces')."
fi

cat <<'MSG'

Ready. Next steps:
  make demo      build the images, start Kafka, Postgres, Redis and the 8 services, run the demo
  make test      run the unit and LangGraph tests (no Docker needed)
The dashboard opens on port 8002 once the stack is up (Ports tab).
MSG
