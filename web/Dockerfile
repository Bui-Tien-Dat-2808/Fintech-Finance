FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY web/requirements-web.txt ./requirements-web.txt
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements-web.txt

COPY web/ ./web/
COPY domain/ ./domain/
COPY shared/ ./shared/
COPY infrastructure/__init__.py ./infrastructure/__init__.py
COPY infrastructure/database/ ./infrastructure/database/
COPY infrastructure/storage/ ./infrastructure/storage/
COPY scripts/run_cloud_pipeline.py ./scripts/run_cloud_pipeline.py

RUN adduser --disabled-password --gecos "" appuser \
    && chown -R appuser:appuser /app

USER appuser

EXPOSE 8000

CMD ["sh", "-c", "uvicorn web.server:app --host 0.0.0.0 --port ${PORT:-8000}"]
