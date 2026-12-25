# Recording image for the terminal demos (docs/media/tapes/*.tape).
#
# The official VHS image (terminal recorder: ttyd + headless Chrome + ffmpeg), plus what
# the tapes run:
#   docker CLI + compose plugin   stop/start Postgres, read worker logs (host's Docker socket)
#   jq                            turn JSON log lines into one readable line each
#   Python 3.12 + project deps    send_burst.py, simulate_duplicates.py, pytest
#
# Built and run by docs/media/record.ps1, joined to the compose network so the
# tapes reach api:8000, postgres:5432, redpanda:9092 and prometheus:9090 by name.

FROM ghcr.io/charmbracelet/vhs:v2.0.1

COPY --from=docker:27-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker:27-cli /usr/local/libexec/docker/cli-plugins/docker-compose \
     /usr/local/libexec/docker/cli-plugins/docker-compose
COPY --from=ghcr.io/astral-sh/uv:0.5 /uv /usr/local/bin/uv

RUN apt-get update \
 && apt-get install -y --no-install-recommends jq \
 && rm -rf /var/lib/apt/lists/*

ENV UV_PYTHON_INSTALL_DIR=/opt/python \
    VIRTUAL_ENV=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1

# Dependencies only (the source is bind-mounted at /repo when recording).
COPY pyproject.toml /build/
COPY src /build/src
RUN uv venv --python 3.12 /opt/venv \
 && uv pip install --python /opt/venv/bin/python "/build[dev]"
