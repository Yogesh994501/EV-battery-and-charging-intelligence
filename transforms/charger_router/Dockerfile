# Build from repo root: docker build -f transforms/charger_router/Dockerfile .
FROM python:3.11-slim

WORKDIR /app
COPY shared /app/shared
COPY transforms/charger_router/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt && pip install --no-cache-dir /app/shared

COPY transforms/charger_router/main.py /app/main.py

ENV PYTHONUNBUFFERED=1
ENV TRANSPORT_MODE=kafka
ENV HEALTHZ_PORT=8082

CMD ["python", "main.py"]
