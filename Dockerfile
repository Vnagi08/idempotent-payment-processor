# One image for both processes: the API (default CMD) and the worker
# (compose overrides the command with `python -m interfaces.worker`).
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    # Installing as root at build time is intended (the app runs as a non-root user).
    PIP_ROOT_USER_ACTION=ignore

WORKDIR /app

# 1) Dependencies only — this layer is cached until pyproject.toml changes.
COPY pyproject.toml ./
RUN python -c "import tomllib; print('\n'.join(tomllib.load(open('pyproject.toml','rb'))['project']['dependencies']))" > /tmp/requirements.txt \
    && pip install -r /tmp/requirements.txt

# 2) Application code — changes often, cheap to rebuild.
COPY src ./src
RUN pip install --no-deps .

# 3) Migrations — run by the one-shot `migrate` compose service (`alembic upgrade head`).
COPY alembic.ini ./
COPY migrations ./migrations

RUN useradd --create-home --uid 10001 app
USER app

EXPOSE 8000
# serve = settings from env + JSON logs; the app's middleware writes the access line.
CMD ["uvicorn", "interfaces.api.app:serve", "--factory", "--no-access-log", "--host", "0.0.0.0", "--port", "8000"]
