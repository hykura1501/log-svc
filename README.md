# Log Processing Service

## Overview
A high-throughput log processing system built with Go, Apache Kafka, and PostgreSQL.

The system uses batching and exactly-once processing semantics to ensure reliability, scalability, and fault tolerance when processing millions of logs.

## Architecture

```text
Producer
   |
   | Kafka messages
   v
Kafka topic: logs
   |
   | consumer group
   v
Consumer
   |
   | pgx batch inserts
   v
PostgreSQL: access_logs
```

## Features
- Configurable log generation rate (TPS)
- Apache Kafka as message broker
- Batch processing for high performance using `pgx` with `UNNEST` array inserts
- PostgreSQL Database integration
- Retry mechanism with exponential backoff on database failures
- Exactly-once semantics via database deduplication (`processed_kafka_messages`)
- Supports multiple Producers and Consumers
- Crash recovery without log loss

## Log Format
The Kafka producer writes JSON messages using this shape:

```json
{
  "timestamp": "2026-06-13T00:00:00Z",
  "ip": "10.1.2.3",
  "method": "GET",
  "path": "/api/users",
  "status": 200
}
```

## Configuration

**Producer Config:**
```properties
TPS=5000
PRODUCER_WORKERS=50
DURATION=30
KAFKA_BROKERS=localhost:9092
KAFKA_TOPIC=logs
```

**Consumer Config:**
```properties
BATCH_SIZE=1000
BATCH_TIMEOUT=100ms
MAX_RETRIES=3
RETRY_BASE_DELAY=100ms
KAFKA_GROUP_ID=log-svc-consumer
```

## Running the Applications

**Start Services (Kafka + PostgreSQL)**
```bash
make up
```

**Build Binaries**
```bash
make deps build
```

**Start Consumer**
```bash
make run-consumer
# Or manually with custom batch size and consumer group:
# ./bin/consumer -batch-size 5000 -kafka-group logs-group
```

**Start Producer**
```bash
make run-producer
# Or manually run a 30-second stress test at 10,000 TPS: 
# ./bin/producer -tps 10000 -workers 100 -duration 30s

# Or run indefinitely with a lower TPS:
# ./bin/producer -tps 2000 -duration 0
```

---

## Demo: Scaling from 1k TPS to 20k TPS

### Scenario 1 — 1,000 TPS with 1 Consumer

**1. Memory before test**

![Memory before — 1k TPS](img/1k-tps-with-1-consumer/memory_before.png)

**2. Start Consumer**

![Consumer running — 1k TPS](img/1k-tps-with-1-consumer/consumer.png)

**3. Start Producer at 1,000 TPS**

```bash
./bin/producer -tps 1000 -duration 30s
```

![Producer result — 1k TPS](img/1k-tps-with-1-consumer/1k-tps.png)

**4. Memory after test**

![Memory after — 1k TPS](img/1k-tps-with-1-consumer/memory_after.png)

**5. Database result**

![Database — 1k TPS](img/1k-tps-with-1-consumer/db.png)

---

### Scenario 2 — 20,000 TPS with 2 Consumers

**1. Memory before test**

![Memory before — 20k TPS](img/20k-tps-with-2-consumer/memory_before.png)

**2. Start 2 Consumers**

![2 Consumers running — 20k TPS](img/20k-tps-with-2-consumer/2-consumer.png)

**3. Start Producer at 20,000 TPS**

```bash
./bin/producer -tps 20000 -workers 100 -duration 30s
```

![Producer result — 20k TPS](img/20k-tps-with-2-consumer/20k-tps.png)

**4. Memory after test**

![Memory after — 20k TPS](img/20k-tps-with-2-consumer/memory_after.png)

**5. Database result**

![Database — 20k TPS](img/20k-tps-with-2-consumer/db.png)

---

## Reliability
- Kafka offsets are committed only after successful PostgreSQL insert.
- Automatic retry on database failures.
- **Deduplication:** The consumer stores every handled Kafka message using `(topic, partition, offset)` as the primary key. If Kafka redelivers a message after a crash or failed offset commit, the duplicate key is ignored and the access log is not inserted again.

## Technology Stack
- Go
- Apache Kafka
- PostgreSQL
- pgx (Go PostgreSQL driver)
