FROM python:3.11-slim

RUN pip install --no-cache-dir kafka-python==2.0.2 "websockets>=15,<18"

WORKDIR /app
COPY bluesky_producer.py /app/bluesky_producer.py

CMD ["python", "-u", "/app/bluesky_producer.py"]
