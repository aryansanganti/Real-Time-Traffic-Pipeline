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

## Clean and reconcile in Silver

Silver records one decision per Kafka coordinate. `accepted` rows feed analytics. `rejected` rows are quarantined with the first failed rule. `duplicate` rows record re-published valid event IDs. Join the ledger to Bronze on topic, partition, and offset to inspect the original bytes.

The validator checks the versioned JSON shape, UUID, segment, event time, counts, speed, occupancy, and weather. It permits arrival within 10 minutes of event time and timestamps up to 30 seconds ahead of Kafka broker time. The first valid occurrence processed wins. An insert-only Delta merge makes batch replay idempotent and keeps accepted rows and quarantine decisions in the same transaction.

## Build the Gold traffic star

| Table | Grain and key |
| --- | --- |
| `fact_traffic_minute` | One road segment per UTC event minute. Key `(minute_utc, segment_id)`. |
| `dim_segment` | One road segment and direction. Key `segment_id`. |
| `dim_minute_of_day` | One minute of the local day. Key `minute_of_day_id`. |

Gold keeps additive counts and sums so BI can recompute weighted speed, occupancy and truck share across arbitrary time ranges. Congestion flags a segment-minute when weighted speed is at or below half the posted limit or average occupancy reaches 75%. The fact includes the service date in Asia/Kolkata. UTC identifies the event bucket.

When a late event passes Silver validation, Gold recomputes the affected minute from the committed Silver data and replaces the fact. Repeating the same batch cannot inflate totals.

`fact_quality_minute` counts records by UTC broker arrival minute, quality status, and reason. It tracks ingestion separately from the traffic fact’s event-time buckets. Each ledger row contributes to exactly one quality reason. Gold writes its two facts in separate Delta transactions. If the second write fails, Spark retries the batch and both merges replace existing totals by key.

## Open the dashboard

```sh
docker compose up -d --build
```

Open [Bengaluru traffic](http://127.0.0.1:8501). Choose a time window and corridor, inspect traffic and data quality, or download the filtered corridor summary. Streamlit reads the Gold Delta tables with delta-rs through a read-only volume. It aggregates speed from its additive numerator and sums vehicle counts before dividing.
