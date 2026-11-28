FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY main.py /app/main.py
ENV PYTHONUNBUFFERED=1
ENV TRANSPORT_MODE=kafka
ENV HEALTHZ_PORT=8081
EXPOSE 8081
CMD ["python", "main.py"]
