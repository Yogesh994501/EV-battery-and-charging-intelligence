# Build from repo root: docker build -f transforms/battery_guardrails/Dockerfile .
FROM python:3.11-slim

WORKDIR /app
COPY shared /app/shared
COPY transforms/battery_guardrails/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt && pip install --no-cache-dir /app/shared

COPY transforms/battery_guardrails/main.py /app/main.py

ENV PYTHONUNBUFFERED=1
ENV TRANSPORT_MODE=kafka
ENV HEALTHZ_PORT=8081

CMD ["python", "main.py"]
