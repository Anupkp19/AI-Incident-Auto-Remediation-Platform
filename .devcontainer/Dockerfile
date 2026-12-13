# Dev container image for GitHub Codespaces.
# The base image ships an apt source for Yarn (dl.yarnpkg.com) whose signing key has expired, which makes
# every `apt-get update` fail and breaks the docker-in-docker feature install. This project does not use
# Yarn, so remove that source before the features run.
FROM mcr.microsoft.com/devcontainers/python:1-3.12-bookworm
RUN rm -f /etc/apt/sources.list.d/yarn.list /etc/apt/sources.list.d/yarn.sources
