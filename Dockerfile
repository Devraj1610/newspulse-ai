FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PORT=8080 \
    NEWS_BACKEND_PORT=8000 \
    NEWS_BACKEND_HOST=127.0.0.1 \
    DB_PATH=/data/news.db \
    BOT_EVENTS_PATH=/data/bot_events.json \
    AVATAR_DIR=/data/uploads/avatars \
    TRUST_PROXY=true \
    COOKIE_SECURE=true

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY auth_backend.py bot.py crypto_backend.py db_adapter.py email_service.py gateway.py index.html news_backend.py notifications_service.py run.py trends_backend.py ./

RUN useradd --create-home --shell /bin/sh appuser \
    && mkdir -p /data/uploads/avatars \
    && chown -R appuser:appuser /app /data

USER appuser

VOLUME ["/data"]

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD python -c "import os, urllib.request; p=os.environ.get('PORT','8080'); urllib.request.urlopen(f'http://127.0.0.1:{p}/api/health', timeout=4)"

CMD ["python", "run.py"]
