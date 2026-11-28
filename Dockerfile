FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py scheduler_core.py ./
COPY templates ./templates
COPY static ./static

RUN useradd --create-home --uid 10001 appuser \
    && mkdir -p /data/bills \
    && chown -R appuser:appuser /app /data
USER appuser

EXPOSE 5000
VOLUME ["/data/bills"]
CMD ["python", "app.py"]
