FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DB_PATH=/data/sender.db \
    RECEIVER_DB_PATH=/receiver-data/receiver.db \
    RECEIVER_URL=http://receiver:8001 \
    ENABLE_HARD_CRASH=1 \
    AUTO_RECOVER=1 \
    PORT=8000

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Single-process threaded Flask server is intentional: the fault injection
# calls os._exit(86), which must terminate the container (PID 1) so compose
# can restart it and exercise crash recovery on the same volume.
RUN mkdir -p /data /receiver-data \
    && useradd --create-home --uid 10001 appuser \
    && chown -R appuser:appuser /data /receiver-data /app
USER appuser

VOLUME ["/data", "/receiver-data"]
EXPOSE 8000 8001

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=5 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2).status == 200 else 1)"

CMD ["python", "app.py"]
