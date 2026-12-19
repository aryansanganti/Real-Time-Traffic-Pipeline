FROM python:3.12-slim-bookworm AS python-base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

FROM python-base AS producer
COPY requirements-producer.txt .
RUN pip install --no-cache-dir -r requirements-producer.txt
COPY traffic/ traffic/
CMD ["python", "-m", "traffic.producer"]
