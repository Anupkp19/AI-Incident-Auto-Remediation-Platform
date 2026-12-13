# Dev container image for GitHub Codespaces.
FROM astral/uv:0.11.32 AS uv

FROM mcr.microsoft.com/devcontainers/python:1-3.12-bookworm
# The base image ships an apt source for Yarn (dl.yarnpkg.com) whose signing key has expired, which makes
# every `apt-get update` fail and breaks the docker-in-docker feature install. This project does not use
# Yarn, so remove that source before the features run.
RUN rm -f /etc/apt/sources.list.d/yarn.list /etc/apt/sources.list.d/yarn.sources
# uv, pinned to the same version as the service images (Astral's official image, also on ghcr.io/astral-sh/uv).
COPY --from=uv /uv /uvx /usr/local/bin/
