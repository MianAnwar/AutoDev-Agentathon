FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATCHWORK_PROCESS_ROLE=worker \
    PATCHWORK_DAEMON_HEALTH=1 \
    WORKSPACE_ROOT=/tmp/patchwork/workspaces

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml README.md ./
COPY alembic.ini ./
COPY app ./app
COPY migrations ./migrations
RUN pip install --no-cache-dir '.[worker,vercel-sandbox]'

CMD ["python", "-m", "app.worker"]
