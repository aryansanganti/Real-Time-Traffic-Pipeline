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

## Generate traffic

```sh
docker compose run --rm --build producer python -m traffic.producer --batches 2
docker compose up -d --build producer
```

The producer sends one observation per road segment every five seconds. It deliberately emits duplicates, malformed records, invalid measurements, and stale events. Set `--bad-rate 0 --duplicate-rate 0` to send only clean data. The road names are illustrative and all measurements are synthetic.

## Land raw Kafka data in Bronze

```sh
docker compose up -d --build pipeline
docker compose logs -f pipeline
```

Bronze keeps the original Kafka key, value, headers, timestamp, topic, partition, and offset. Spark uses an append-only Delta sink and a dedicated checkpoint. Both are stored in the Compose `lake` volume.
