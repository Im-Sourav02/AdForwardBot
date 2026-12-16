FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && apt-get purge -y --auto-remove gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*

COPY bot/ ./bot/

RUN useradd --create-home --shell /bin/bash appuser \
    && mkdir -p /app/tmp_downloads /app/logs \
    && chown -R appuser:appuser /app

USER appuser

CMD ["python", "-m", "bot.main"]
