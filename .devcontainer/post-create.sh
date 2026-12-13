#!/usr/bin/env bash
# Runs once when the codespace (or local dev container) is created.
# Installs uv and Poetry, then builds the project's virtualenv from uv.lock.
# Docker and Docker Compose come from the docker-in-docker feature in devcontainer.json.
set -euo pipefail

UV_VERSION="0.11.32"
POETRY_VERSION="2.4.3"
export PATH="$HOME/.local/bin:$PATH"

if ! command -v uv >/dev/null 2>&1 || [ "$(uv --version | cut -d' ' -f2)" != "$UV_VERSION" ]; then
  echo ">> installing uv $UV_VERSION"
  curl -LsSf "https://astral.sh/uv/$UV_VERSION/install.sh" | sh
fi

if ! command -v make >/dev/null 2>&1; then
  echo ">> installing make"
  sudo apt-get update -qq && sudo apt-get install -y -qq make
fi

echo ">> installing Poetry $POETRY_VERSION (for make poetry-check)"
uv tool install --quiet "poetry==$POETRY_VERSION"

echo ">> creating .venv from uv.lock"
uv sync --all-packages --frozen --python "$(command -v python3)"

cat <<'MSG'

Ready. Next steps:
  make demo      build the images, start Kafka, Postgres, Redis and the 8 services, run the demo
  make test      run the unit and LangGraph tests (no Docker needed)
The dashboard opens on port 8002 once the stack is up (Ports tab).
MSG
