# High-Performance Data Streaming

> Production-grade Kafka streaming system achieving 200k messages/second with sub-50ms p99 latency

A high-throughput data streaming platform built with Apache Kafka and Apache Spark, designed to process 720 million financial transaction records per hour. This project demonstrates enterprise-scale streaming architecture, performance optimization, and real-time data processing capabilities.

---

## Architecture Overview

```
┌─────────────────┐      ┌─────────────────────────────────┐      ┌──────────────────┐
│  Python         │      │   Kafka Cluster (KRaft)         │      │  Spark Streaming │
│  Producers      │─────▶│   ┌─────┬─────┬─────┐          │─────▶│  Consumers       │
│                 │      │   │ B-1 │ B-2 │ B-3 │          │      │                  │
│ • confluent-    │      │   └─────┴─────┴─────┘          │      │ • Structured     │
│   kafka (C lib) │      │   24 Partitions × RF=2          │      │   Streaming      │
│ • 16 threads    │      │   LZ4 Compression               │      │ • Aggregations   │
│ • 1MB batches   │      │   Min ISR=2                     │      │ • Windowing      │
│ • Async sends   │      └─────────────────────────────────┘      └──────────────────┘
└─────────────────┘                                                         │
        │                                                                   │
        │                                                                   ▼
        │                                                         ┌──────────────────┐
        └────────── Transaction Data (JSON) ────────────────────▶│  Analytics DB    │
                    • 100k unique accounts                        │  • Hourly stats  │
                    • 10k unique merchants                        │  • Anomalies     │
                    • 5 currencies                                └──────────────────┘
```

### Key Components

1. **High-Performance Producer** ([high_performance_producer.py](high_performance_producer.py))
   - Built on confluent-kafka (librdkafka) - 30x faster than kafka-python
   - 16 parallel producer threads for maximum throughput
   - 1MB batches with 10ms linger time
   - Lock-free queue architecture

2. **Kafka Cluster** ([docker-compose.yml](docker-compose.yml))
   - 3-node KRaft cluster (no ZooKeeper dependency)
   - 24 partitions per topic for parallel processing
   - Replication factor 3 for fault tolerance
   - LZ4 compression (4:1 ratio, minimal CPU overhead)

3. **Spark Streaming** ([spark-apps/](spark-apps/))
   - Structured Streaming with micro-batching
   - Real-time aggregations and windowing
   - Exactly-once semantics with checkpointing

4. **Transaction Generator** ([transaction_producer.py](transaction_producer.py))
   - Realistic financial transaction simulation
   - 100k accounts, 10k merchants, 5 currencies
   - 4 transaction types with weighted distribution

---

## Technology Stack


| Technology | Reason | Alternative Considered |
|------------|--------|------------------------|
| **confluent-kafka** | C-based librdkafka provides 30x better throughput than kafka-python | kafka-python (too slow) |
| **Kafka KRaft** | Eliminates ZooKeeper dependency, simpler ops, better performance | ZooKeeper-based (legacy) |
| **LZ4 Compression** | Best throughput/CPU trade-off (4:1 ratio, <5% CPU) | Snappy, ZSTD (slower) |
| **Spark Structured Streaming** | Unified batch/streaming API, exactly-once semantics | Flink (more complex) |
| **Anaconda Python 3.12** | Required for python-snappy compression support | System Python 3.13 (missing libs) |

### Dependencies

- **Apache Kafka 3.6+** (KRaft mode)
- **Apache Spark 3.5+**
- **Python 3.11+**
- **confluent-kafka 2.3.0** (Python client)
- **pyspark 3.5.0**
- **Docker & Docker Compose**

---

## Quick Start

### Prerequisites

```bash
# Required
- Docker Desktop (for Kafka cluster)
- Python 3.11+ with Anaconda
- 16GB RAM minimum
- 4+ CPU cores

# Optional
- Java 11+ (for Spark applications)
- Maven 3.8+ (for Java consumer)
```

### 1. Clone and Setup

```bash
git clone <repository-url>
cd high-performance-data-streaming

# Install Python dependencies (use Anaconda Python 3.12)
/opt/anaconda3/bin/python3 -m pip install -r requirements.txt

# Optional: Copy and customize environment variables
cp .env.example .env
```

### 2. Start Kafka Cluster

```bash
# Start 3-node Kafka cluster
make docker-up

# Wait for cluster to be ready (~30 seconds)
# Check cluster health
docker ps | grep kafka
```

### 3. Create Topics

```bash
# Create transactions topic (24 partitions, RF=2)
make create-topics

# Verify topic creation
make list-topics
```

### 4. Run Producer

**Single Producer (Development & Quick Testing)**

```bash
# Quick test with defaults (10k/sec for 60 seconds)
make run-producer

# Custom rate and duration
make run-producer RATE=100000 DURATION=300

# With burst pattern
make run-producer RATE=100000 DURATION=300 PATTERN=burst
```

**Python Multi-Producer (High Throughput - 200k msg/sec)**

Best for: Quick setup, no build required, ~50k/sec per process

```bash
# Run with defaults (4 producers × 50k/sec = 200k total)
make run-python-multi-producer

# Custom configuration
make run-python-multi-producer PRODUCERS=4 RATE=50000 DURATION=3600 THREADS=4

```

**Java Parallel Producer (Maximum Performance)**

Best for: Production load testing, 200k+/sec per process, sustained throughput

```bash
# Build Java producer (one-time setup)
make build-java-producer

# Run with defaults (4 processes × 8 threads)
make run-java-parallel-producer

# High-throughput stress test
make run-java-parallel-producer PROCESSES=4 DURATION=3600 THREADS=16

```

**Comparison:**
- **Single**: Development, quick tests, ~10-100k msg/sec
- **Python Multi**: Fast setup, 200k msg/sec combined, no build step
- **Java Parallel**: Production testing, 200k+ msg/sec per process, requires Maven build


### 5. Run Spark Consumer

**Option A: Local Mode (Recommended for Development)**
```bash
make run-spark
```

**Option B: Cluster Mode (Production-like)**

Note: Requires `SPARK_WORKER_MEMORY ≥ 2G` in [docker-compose.yml](docker-compose.yml)

```bash
# Run with defaults (1g executor, 1g driver)
make run-spark-cluster

# Custom memory allocation
make run-spark-cluster EXECUTOR_MEM=2g DRIVER_MEM=2g
```

### 6. Verify End-to-End Pipeline

```bash
# Run complete integration test
make test

# This will:
# 1. Start Kafka cluster
# 2. Create topics
# 3. Run Spark consumer
# 4. Produce 1M test records
# 5. Verify processing
# 6. Report metrics
```

---

## Project Structure

```
high-performance-data-streaming/
├── README.md                         # This file
├── config.py                         # Centralized configuration
├── .env.example                      # Environment variable template
├── Makefile                          # Common commands
├── requirements.txt                  # Python dependencies
├── docker-compose.yml                # Kafka cluster definition
│
├── Python Producers
│   ├── high_performance_producer.py  # Generic high-throughput producer
│   ├── transaction_producer.py       # Transaction generator and runner
│   └── create_topic.py              # Topic management CLI
│
├── Spark Applications
│   └── spark-apps/
│       └── transaction_aggregation.py  # Real-time aggregations with windowing
│
├── Java Consumer
│   └── java/
│       ├── pom.xml                   # Maven configuration
│       └── src/main/java/...         # Java Kafka consumer
│
├── Scripts
│   └── scripts/
│       └── setup.sh                  # Environment setup
│
├── Tests
│   ├── test_pipeline.sh              # End-to-end integration test
│   └── test/                         # Unit tests
│
└── Documentation
    └── docs/
        ├── ARCHITECTURE.md                   # System design details
        ├── HIGH_THROUGHPUT_STREAMING_TEST.md # Production stress test
        ├── TESTING_GUIDE.md                  # Application testing procedures
        └── TRANSACTION_SCHEMA.md             # Data schema
```

---

## Documentation

- **[Architecture](docs/ARCHITECTURE.md)** - System design and components deep-dive
- **[Performance Testing](docs/HIGH_THROUGHPUT_STREAMING_TEST.md)** - Production stress test (200k msg/sec)
- **[Application Testing](docs/TESTING_GUIDE.md)** - Spark Structured Streaming application testing
- **[Transaction Schema](docs/TRANSACTION_SCHEMA.md)** - Data format specification and examples

---

## Contributing

This project is maintained as a portfolio demonstration of high-performance streaming systems.

### Best Practices Demonstrated

- ✅ Centralized configuration management
- ✅ Environment-based configuration
- ✅ Comprehensive error handling
- ✅ Production-grade logging
- ✅ Performance monitoring
- ✅ Integration testing
- ✅ Clear documentation
- ✅ Type hints and docstrings

---