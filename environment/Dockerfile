FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    RANKSTREAM_APP_DIR=/app

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY pipeline /app/pipeline

RUN mkdir -p /app/data /app/work && \
    python -m pipeline.seed_events --seed 202608394 --count 60000 --out /app/data/events_60k.jsonl

CMD ["bash"]
