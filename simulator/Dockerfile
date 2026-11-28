# Build from repo root: docker build -f simulator/Dockerfile .
FROM python:3.11-slim

WORKDIR /app
COPY shared /app/shared
COPY simulator/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt && pip install --no-cache-dir /app/shared

COPY simulator/fleet_engine.py /app/fleet_engine.py
COPY simulator/app.py /app/app.py

ENV PYTHONUNBUFFERED=1
ENV TRANSPORT_MODE=kafka
ENV SIMULATOR_PORT=8001

EXPOSE 8001
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8001"]
