# Real-Time Traffic Pipeline

A local data engineering project that turns synthetic road-sensor events into analytics-ready Delta Lake tables.

## Start Kafka

Use Docker Desktop and Docker Compose on macOS.

```sh
docker compose up -d kafka kafka-init
docker compose logs kafka-init
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --describe --topic traffic.events.v1
```

The host listener is `127.0.0.1:19092`. Compose services use `kafka:9092`.
