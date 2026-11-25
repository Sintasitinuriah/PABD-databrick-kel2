FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DELTA_ROOT=/delta \
    BUKTI_DIR=/app/bukti \
    DATA_DIR=/app/data \
    SNAPSHOT_PATH=/app/static/data/snapshot.json \
    LOG_DB_PATH=/app/logs/monitoring.db \
    ROOT_PATH=/pabd-kel2

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY app /app/app
COPY static /app/static

RUN useradd --create-home --shell /bin/sh appuser \
    && mkdir -p /app/logs \
    && chown -R appuser:appuser /app
USER appuser

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/api/health', timeout=3)" || exit 1

CMD ["sh", "-c", "exec uvicorn app.main:app --host 0.0.0.0 --port 8000 --root-path \"${ROOT_PATH:-}\" --proxy-headers --forwarded-allow-ips=*"]
