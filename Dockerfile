# Slim base: the service is I/O bound, so a bigger image buys nothing.
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

# curl is here for the container healthcheck, not for the application.
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

# Dependencies before source: application edits then reuse the cached pip layer
# instead of reinstalling everything on each build.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# A compromised web process should not be able to rewrite its own code.
RUN groupadd -r appuser && useradd -r -g appuser appuser

COPY . .

# The database lives on a mounted volume, so its directory must be writable by
# the unprivileged user the container actually runs as.
RUN mkdir -p /app/data && chown -R appuser:appuser /app

USER appuser
EXPOSE 8000

# Docker restarts the container when this fails, which only helps if the check
# exercises the app rather than just proving the port is open.
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -fsS http://localhost:8000/health || exit 1

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
