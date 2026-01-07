# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

High-performance financial transaction streaming platform designed to ingest, process, and analyze transaction records at 200,000 messages/second using Kafka and Spark.

## Python Environment - CRITICAL

**MUST use Anaconda Python 3.12**, not system Python 3.13:

```bash
/opt/anaconda3/bin/python3 [script.py]
```

The `python-snappy` compression library required for Kafka is only installed in Anaconda Python 3.12. Using system Python 3.13 will cause "Libraries for snappy compression codec not found" errors.

## Common Commands

### Infrastructure

```bash
# Start all services (Kafka cluster, Spark, Schema Registry, UI)
docker compose up -d

# Check service status
docker compose ps

# View Kafka UI (monitoring)
open http://localhost:8080

# View Spark Master UI
open http://localhost:8082

# View Spark History Server
open http://localhost:18080
```

### Topic Management

```bash
# Create transactions topic with defaults (24 partitions, RF=2)
/opt/anaconda3/bin/python3 scripts/create_topic.py transactions

# Create transactions topic with custom partitions and replication factor
/opt/anaconda3/bin/python3 scripts/create_topic.py transactions -p 24 -r 2     # 24 partitions, RF=2
/opt/anaconda3/bin/python3 scripts/create_topic.py transactions -p 100 -r 1    # 100 partitions, RF=1

# Valid ranges:
#   - Partitions: 1-1000 (recommended: 12-24 for 200k msg/s)
#   - Replication Factor: 1-3 (limited by broker count)

# Show help
/opt/anaconda3/bin/python3 scripts/create_topic.py --help

# List all topics
/opt/anaconda3/bin/python3 scripts/create_topic.py --list

# Describe topic details
/opt/anaconda3/bin/python3 scripts/create_topic.py --describe transactions

# Delete topic
/opt/anaconda3/bin/python3 scripts/create_topic.py --delete transactions
```

### Python Producer

```bash
# Quick test (10k/sec for 20 seconds)
/opt/anaconda3/bin/python3 transaction_producer.py --rate 10000 --duration 20

# Production rate (200k/sec for 1 hour)
/opt/anaconda3/bin/python3 transaction_producer.py --rate 200000 --duration 3600

# With custom threads
/opt/anaconda3/bin/python3 transaction_producer.py --rate 200000 --threads 16

# Load patterns
/opt/anaconda3/bin/python3 transaction_producer.py --rate 200000 --pattern steady
/opt/anaconda3/bin/python3 transaction_producer.py --rate 200000 --pattern burst
/opt/anaconda3/bin/python3 transaction_producer.py --rate 200000 --pattern random
```

### Java Producer (Higher Performance)

```bash
# Build Java producer (run from project root)
mvn -f java/pom.xml clean package

# Run Java producer (1 million records)
java -jar java/target/transaction-producer-1.0-SNAPSHOT.jar \
  --bootstrap-servers localhost:9092,localhost:9093,localhost:9094 \
  --topic transactions \
  --threads 8 \
  --records 1000000

# High-throughput test (200k msg/sec for 60 seconds)
java -jar java/target/transaction-producer-1.0-SNAPSHOT.jar \
  --threads 16 \
  --target-rate 200000 \
  --duration 60 \
  --batch-size 2097152 \
  --linger-ms 20
```

### Spark Streaming

```bash
# Submit Spark job to cluster (visible in Master UI at http://localhost:8082)
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  /opt/spark-apps/transaction_aggregation.py
```

### Testing

```bash
# Python Kafka integration tests
/opt/anaconda3/bin/python3 test/test_kafka_python.py

# Verify Java producer messages
/opt/anaconda3/bin/python3 verify_java_message.py

# Kafka cluster health check
./test/test-kafka.sh

# Producer-consumer integration test
./test/test-producer-consumer.sh
```

### Monitoring

```bash
# View producer logs
tail -f producer.log

# View Kafka logs
docker compose logs kafka-1 -f

# Check resource usage
docker stats

# Consume messages from Kafka
docker exec kafka-1 kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic transactions \
  --from-beginning \
  --max-messages 5
```

## Architecture

### System Components

```
KAFKA CLUSTER (KRaft Mode)
├── kafka-1, kafka-2, kafka-3 (3 brokers)
├── Schema Registry (port 8081)
└── Kafka UI (port 8080)

PRODUCERS
├── Python: high_performance_producer.py (16 threads)
└── Java: TransactionProducerCLI (configurable threads)

SPARK CLUSTER (Standalone)
├── Spark Master (port 7077, UI: 8082)
├── Spark Workers (3x, ports 8083-8085)
└── Spark History Server (port 18080)

SPARK APPLICATIONS
└── transaction_aggregation.py (reads transactions, aggregates by merchant)
```

### Data Flow

1. **Transaction Generation**: TransactionGenerator creates realistic financial records (100K accounts, 10K merchants)
2. **Serialization**: JSON serialization with LZ4 compression
3. **Kafka Ingestion**: 24 partitions, RF=2, round-robin distribution
4. **Spark Processing**: Structured Streaming with windowed aggregations
5. **Output**: Results to Kafka topic or Parquet files in `spark-data/`

### Key Topics

- `transactions`: Main topic (24 partitions, RF=2, 7-day retention, LZ4 compression)

### Transaction Schema

```json
{
  "transaction_id": "UUID",
  "timestamp": "ISO-8601 with microseconds",
  "account_id": "acc_00000001 to acc_00100000",
  "transaction_type": "debit|credit|transfer|payment",
  "amount": 125.50,
  "currency": "USD|EUR|GBP|JPY|AUD",
  "merchant_id": "merch_000001 to merch_010000",
  "status": "completed|pending|failed",
  "metadata": {
    "channel": "mobile|web|atm|pos",
    "device_id": "device_XXXXX",
    "ip_address": "192.168.1.100"
  }
}
```

**Distribution**:
- Transaction types: debit (40%), credit (30%), transfer (20%), payment (10%)
- Status: completed (90%), pending (8%), failed (2%)

## Project Structure

```
/
├── docker-compose.yml           # Infrastructure (Kafka, Spark, Registry, UI)
├── requirements.txt             # Python dependencies
├── high_performance_producer.py # Base Kafka producer
├── transaction_producer.py      # Transaction-specific producer
├── transaction_producer.py  # CLI runner with metrics
├── scripts/create_topic.py              # Topic management utility
├── verify_java_message.py       # Java producer verification
├── java/                        # Java producer implementation
│   ├── pom.xml                  # Maven build config
│   └── src/main/java/com/transaction/
│       ├── TransactionProducerCLI.java
│       ├── producer/HighPerformanceProducer.java
│       └── generator/TransactionGenerator.java
├── spark-apps/
│   └── transaction_aggregation.py  # Spark Structured Streaming app
├── scripts/
│   └── setup.sh                 # Initial setup script
├── test/
│   ├── test_kafka_python.py        # Python integration tests
│   ├── test-kafka.sh               # Cluster health check
│   └── test-producer-consumer.sh   # Integration test
├── docs/                        # Comprehensive documentation
│   ├── ARCHITECTURE.md          # System design and architecture
│   ├── TESTING_GUIDE.md                 # Testing procedures
│   ├── TRANSACTION_SCHEMA.md            # Data schema reference
│   └── HIGH_THROUGHPUT_STREAMING_TEST.md # Production stress test (200k msg/sec)
└── spark-data/                  # Spark checkpoints and event logs
    ├── checkpoints/
    └── spark-events/
```

## Performance Configuration

### Kafka Broker Tuning

- 8 network threads, 8 I/O threads
- 102400 byte socket buffers
- LZ4 compression (fastest)
- min.insync.replicas=1 (speed over durability)

### Producer Tuning

**Python**:
- 16 concurrent producer threads
- 1MB batch size, 10ms linger
- acks=1 (leader acknowledgment)
- LZ4 compression

**Java** (higher performance):
- Configurable threads (8-16 recommended)
- 1-2MB batch size, 10-20ms linger
- acks=0 (fire-and-forget for max speed)
- 128MB buffer memory
- 10 max in-flight requests

### Spark Tuning

- 24 shuffle partitions (3 workers)
- RocksDB state store for checkpointing
- Checkpoint location: `/opt/spark-data/checkpoints`

## Performance Targets

- **Throughput**: 200,000 msg/sec sustained (720M/hour)
- **Python Producer**: ~50k msg/sec per instance
- **Java Producer**: 200k+ msg/sec
- **Batch Size**: 8-10MB with LZ4 compression
- **Expected Efficiency**: 80-100% of target rate

## Multi-Language Implementation

Both Python and Java producers are **drop-in replacements**:
- Same Kafka topic (`transactions`)
- Same JSON schema
- Same partitioning strategy (round-robin, no key)
- Compatible with PySpark consumers

Choose based on requirements:
- **Python**: Rapid development, lower throughput (~50k/sec)
- **Java**: Production workloads, higher throughput (200k+/sec)

## Infrastructure Services

**Kafka Cluster** (KRaft mode, no ZooKeeper):
- 3 nodes: kafka-1, kafka-2, kafka-3
- Ports: 9092-9094 (client), 19092-19094 (internal)
- 4.0 CPU limit, 2GB RAM limit per node

**Spark Cluster** (Standalone):
- Master: port 7077, UI on 8082
- 3 Workers: 1 core, 768MB RAM each
- History Server: port 18080

**Monitoring**:
- Kafka UI: http://localhost:8080
- Schema Registry: port 8081

## State Management

- Spark checkpoints stored in `spark-data/checkpoints/`
- Spark event logs in `spark-data/spark-events/`
- Java logs in `java/logs/`
- Python logs in `producer.log` (root directory)

## Troubleshooting

**Snappy compression error**: Use `/opt/anaconda3/bin/python3` instead of `python3`

**Low throughput**: Increase producer threads to match partition count (12)

**Connection refused**: Verify Kafka is running with `docker compose ps`

**Topic not found**: Run `/opt/anaconda3/bin/python3 scripts/create_topic.py transactions`

**Memory issues (Java)**: Increase JVM heap: `java -Xms2g -Xmx4g -jar ...`
