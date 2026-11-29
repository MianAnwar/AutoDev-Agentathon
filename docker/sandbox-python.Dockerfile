FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

USER 65532:65532
WORKDIR /workspace

# Install project-specific test tools and dependencies into a trusted image at build time.
# Do not install dependencies from the submitted repository during a run.
