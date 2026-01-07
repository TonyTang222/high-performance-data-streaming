# High-Throughput Streaming Test Guide

**Goal**: Test end-to-end streaming pipeline at 200,000 transactions/second (720M transactions per hour)

## Related Documentation

- **[README.md](../README.md#quick-start)** - Getting started with basic producer setup
- **[TESTING_GUIDE.md](TESTING_GUIDE.md)** - Comprehensive testing: Daily development and infrastructure testing
- **[README.md](../README.md#performance-tuning)** - Producer configuration and optimization techniques

> **Note**: This guide focuses on production-scale stress testing. For general testing procedures, see [TESTING_GUIDE.md](TESTING_GUIDE.md).

---

## Test Architecture

```
Transaction Producer → Kafka (transactions topic) → Spark Streaming → Kafka (transaction-aggregations topic) → Kafka UI
    200k/sec              24 partitions                                      24 partitions                Monitor
```

**Pipeline Components:**
1. **Producer**: Generates 200k transactions/second
2. **Kafka Input**: `transactions` topic (24 partitions, RF=2)
3. **Spark Streaming**: Aggregates by merchant_id (filters completed transactions)
4. **Kafka Output**: `transaction-aggregations` topic (24 partitions, RF=2)
5. **Monitoring**: Kafka UI + Spark UI

---

## Pre-Flight Checklist

### ✅ Infrastructure Status

```bash
# All services should be running and healthy
docker compose ps
```

**Expected:**
- ✅ kafka-1, kafka-2, kafka-3 (healthy)
- ✅ spark-master, spark-worker-1, spark-worker-2, spark-worker-3 (running)
- ✅ schema-registry (healthy)
- ✅ kafka-ui (running)

### ✅ Topics Configuration

```bash
# Both topics should have 24 partitions
/opt/anaconda3/bin/python3 scripts/create_topic.py --describe transactions
/opt/anaconda3/bin/python3 scripts/create_topic.py --describe transaction-aggregations
```

**Expected:**
- ✅ transactions: 24 partitions
- ✅ transaction-aggregations: 24 partitions

---

## Test Plan

### Phase 1: Quick Test (1 minute)

**Purpose**: Verify the complete pipeline works before running the full test

**Step 1: Start Spark Streaming Job**

```bash
# In Terminal 1 - Submit Spark job to the cluster
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  --conf spark.sql.streaming.checkpointLocation=/opt/spark-data/checkpoints \
  /opt/spark-apps/transaction_aggregation.py
```

**What to monitor:**
- Spark UI: http://localhost:4040
- Check for "Active Streaming Queries (2)"
- Console output showing merchant aggregations

**Step 2: Run Test Producer (1 minute, 10k/sec)**

```bash
# In Terminal 2 - Run producer
/opt/anaconda3/bin/python3 transaction_producer.py \
  --rate 10000 \
  --duration 60 \
  --pattern steady
```

**Expected Results:**
- ~600,000 transactions produced in 60 seconds
- Success rate: 100%
- Throughput: ~8,000-10,000 msg/s
- Bandwidth: ~2-3 MB/s

**Step 3: Verify Results**

```bash
# Check Kafka UI
# Open: http://localhost:8080
# Navigate: Topics → transaction-aggregations → Messages
# Verify: merchant_id appears in the "Key" column
```

**Expected in Kafka UI:**
- Key column shows: `merchant_1`, `merchant_2`, etc.
- Value column shows JSON with: `{"merchant_id":"merchant_1","total_amount":12345.67,"transaction_count":42}`

---

### Phase 2: Full Production Test (1 hour, 720M transactions)

**WARNING**: This will generate ~120-150 GB of data. Ensure you have sufficient disk space.

**Step 1: Verify Spark Job is Still Running**

```bash
# Check Spark UI
curl -s http://localhost:4040 | grep -q "Spark" && echo "✅ Spark job running" || echo "❌ Spark job not running"
```

If not running, restart it from Phase 1, Step 1.

**Step 2: Run Full Production Test**

```bash
# In Terminal 2 - Run producer for 1 hour at 200k/sec
/opt/anaconda3/bin/python3 transaction_producer.py \
  --rate 200000 \
  --duration 3600 \
  --pattern steady \
  --threads 8
```

**Expected Results:**
- Duration: 3600 seconds (1 hour)
- Target: 200,000 transactions/second
- Expected total: ~720 million transactions
- Estimated bandwidth: ~110-120 MB/s
- Total data: ~400-450 GB (before Kafka compression)

---

## Real-Time Monitoring

### Terminal 1: Spark Streaming Output

Watch for console aggregations:
```
+-------------+------------+------------------+
|merchant_id  |total_amount|transaction_count |
+-------------+------------+------------------+
|merchant_123 |123456.78   |1234              |
|merchant_456 |654321.99   |5678              |
+-------------+------------+------------------+
```

### Terminal 2: Producer Metrics

Watch for performance metrics every 10 seconds:
```
Performance Metrics | Messages: 3,330,000 | Failed: 0 | Throughput: 200,000 msg/s | Bandwidth: 113.00 MB/s
```

### Browser 1: Spark UI (http://localhost:4040)

**What to monitor:**
- **Streaming Tab**:
  - Active Streaming Queries: 2
  - Input Rate: Should be ~200k records/sec
  - Processing Time: Should be stable
  - Batch Processing Time: Should be < trigger interval

- **Executors Tab**:
  - All 3 workers should show activity
  - Memory usage
  - Task metrics

### Browser 2: Kafka UI (http://localhost:8080)

**What to monitor:**
- **Topics → transactions**:
  - Messages per second: ~200k
  - Size on disk (increasing)
  - Partition distribution

- **Topics → transaction-aggregations**:
  - Messages per second: lower (aggregated data)
  - **Key column**: Shows merchant_id ✅
  - Value column: Shows aggregated JSON

### Browser 3: Spark Master UI (http://localhost:8082)

**What to monitor:**
- Workers alive: 3
- Cores in use
- Memory used
- Running applications

---

## Test Monitoring Commands

### Check Producer Progress

```bash
# Watch producer log in real-time
tail -f producer.log

# Count total messages produced
grep "Total Transactions Sent" producer.log
```

### Check Kafka Topic Stats

```bash
# Check message count in transactions topic
docker exec -it kafka-1 kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic transactions

# Check message count in transaction-aggregations topic
docker exec -it kafka-1 kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic transaction-aggregations
```

### Check Disk Usage

```bash
# Monitor Docker volumes
docker system df -v

# Check Kafka broker disk usage
docker exec -it kafka-1 df -h /var/lib/kafka/data
docker exec -it kafka-2 df -h /var/lib/kafka/data
docker exec -it kafka-3 df -h /var/lib/kafka/data
```

### Check System Resources

```bash
# Monitor Docker container resources
docker stats

# Watch for high CPU/memory usage on:
# - kafka-1, kafka-2, kafka-3
# - spark-master, spark-worker-1, spark-worker-2, spark-worker-3
```

---

## Success Criteria

### ✅ Producer

- [ ] No failed messages (Failed: 0)
- [ ] Throughput >= 90% of target (>= 300k msg/s for full test)
- [ ] Total messages close to expected (~720 million for 1 hour test at 200k msg/sec)
- [ ] No errors in producer.log

### ✅ Kafka

- [ ] All 3 brokers healthy
- [ ] Messages distributed across all 24 partitions
- [ ] No consumer lag warnings
- [ ] No disk space errors

### ✅ Spark Streaming

- [ ] Both streaming queries active throughout test
- [ ] No failed batches
- [ ] Processing time stable (not increasing)
- [ ] No out-of-memory errors
- [ ] Console shows aggregated data

### ✅ Output Verification

- [ ] transaction-aggregations topic has messages
- [ ] merchant_id visible in Kafka UI "Key" column ✅
- [ ] Aggregated values look correct (total_amount, transaction_count)
- [ ] No duplicate merchant_id keys (each update should replace)

---

## Troubleshooting

### Issue 1: Producer Throughput Too Low

**Symptoms**: Throughput < 200k msg/s

**Solutions**:
```bash
# Increase producer threads
/opt/anaconda3/bin/python3 transaction_producer.py \
  --rate 200000 \
  --threads 12 \
  --duration 3600

# Or reduce target rate temporarily
/opt/anaconda3/bin/python3 transaction_producer.py \
  --rate 200000 \
  --duration 3600
```

### Issue 2: Spark Streaming Lag

**Symptoms**: Processing time increasing, batches backing up

**Solutions**:
```bash
# Stop current job (Ctrl+C in Terminal 1)

# Restart with more resources
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --executor-memory 3G \
  --total-executor-cores 6 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  /opt/spark-apps/transaction_aggregation.py
```

### Issue 3: Kafka Disk Full

**Symptoms**: "No space left on device" errors

**Solutions**:
```bash
# Stop producer immediately (Ctrl+C)

# Check disk usage
docker system df -v

# Clean old data
docker exec -it kafka-1 kafka-configs \
  --bootstrap-server localhost:9092 \
  --entity-type topics \
  --entity-name transactions \
  --alter \
  --add-config retention.ms=3600000  # 1 hour retention
```

### Issue 4: merchant_id Not Showing in Key Column

**Symptoms**: Key column empty or shows binary data

**Solution**:
- This should be fixed with the updated code
- Restart Spark job to pick up changes
- Delete checkpoint: `rm -rf spark-data/checkpoints/transaction-agg`
- Restart Spark job

### Issue 5: Out of Memory Errors

**Symptoms**: Spark executors failing with OOM errors

**Solutions**:
```bash
# Increase executor memory
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --executor-memory 4G \
  --driver-memory 2G \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  /opt/spark-apps/transaction_aggregation.py
```

---

## Performance Benchmarks

### Expected Performance (1 hour test)

| Metric | Target | Acceptable Range |
|--------|--------|------------------|
| **Producer Rate** | 200,000 msg/s | 180,000 - 220,000 |
| **Total Messages** | 720 million | 650 - 790 million |
| **Producer Bandwidth** | ~113 MB/s | 100 - 120 MB/s |
| **Success Rate** | 100% | > 99.9% |
| **Spark Input Rate** | 200,000 rec/s | 300,000 - 200,000 |
| **Spark Processing Time** | < 5 sec/batch | < 10 sec |
| **Kafka Lag** | 0 | < 100,000 messages |
| **Disk Usage** | ~400 GB | varies |

### Quick Test Performance (1 minute test)

| Metric | Target | Acceptable Range |
|--------|--------|------------------|
| **Producer Rate** | 10,000 msg/s | 8,000 - 10,000 |
| **Total Messages** | 600,000 | 480,000 - 600,000 |
| **Producer Bandwidth** | ~3 MB/s | 2.5 - 3.5 MB/s |
| **Success Rate** | 100% | > 99.9% |
| **Spark Input Rate** | 10,000 rec/s | 8,000 - 10,000 |

---

## Post-Test Verification

### Check Final Statistics

```bash
# Producer final stats (in Terminal 2 output)
grep "Final Statistics" -A 20 producer.log

# Expected output:
# Total Transactions Sent:    719,280,000
# Total Failures:             0
# Success Rate:               100.00%
# Average Throughput:         199,800 transactions/second
```

### Verify Kafka Messages

```bash
# Count messages in transactions topic
docker exec -it kafka-1 kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic transactions | awk -F: '{sum += $3} END {print "Total messages:", sum}'

# Count messages in transaction-aggregations topic
docker exec -it kafka-1 kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic transaction-aggregations | awk -F: '{sum += $3} END {print "Total aggregations:", sum}'
```

### Sample Output Data

```bash
# Check sample aggregated messages
docker exec -it kafka-1 kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic transaction-aggregations \
  --from-beginning \
  --max-messages 5 \
  --property print.key=true \
  --property key.separator=" => "

# Expected output:
# merchant_123 => {"merchant_id":"merchant_123","total_amount":1234567.89,"transaction_count":12345}
# merchant_456 => {"merchant_id":"merchant_456","total_amount":9876543.21,"transaction_count":98765}
```

---

## Cleanup After Test

### Option 1: Keep Data for Analysis

```bash
# Stop Spark job (Ctrl+C in Terminal 1)
# Data remains in Kafka for 7 days (default retention)
```

### Option 2: Clean All Data

```bash
# Stop Spark job (Ctrl+C in Terminal 1)

# Delete topics
/opt/anaconda3/bin/python3 scripts/create_topic.py --delete transactions
/opt/anaconda3/bin/python3 scripts/create_topic.py --delete transaction-aggregations

# Recreate topics
make create-topics

# Delete checkpoints
rm -rf spark-data/checkpoints/transaction-agg

# Clean producer logs
rm producer.log
```

### Option 3: Clean Docker Volumes (Nuclear Option)

```bash
# ⚠️ WARNING: This deletes ALL Kafka data

# Stop all services
docker compose down

# Remove volumes
docker volume rm \
  high_performance_data_streaming_kafka-1-data \
  high_performance_data_streaming_kafka-2-data \
  high_performance_data_streaming_kafka-3-data

# Restart services
docker compose up -d

# Wait for services to be healthy
sleep 30

# Recreate topics
make create-topics
```

---

## Quick Command Reference

```bash
# Start Spark streaming job
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  /opt/spark-apps/transaction_aggregation.py

# Run 1-minute test
/opt/anaconda3/bin/python3 transaction_producer.py --rate 10000 --duration 60

# Run 1-hour production test
/opt/anaconda3/bin/python3 transaction_producer.py --rate 200000 --duration 3600 --threads 8

# Monitor producer
tail -f producer.log

# Check Spark UI
open http://localhost:4040

# Check Kafka UI
open http://localhost:8080

# Check system resources
docker stats
```

---

## Next Steps After Successful Test

1. ✅ **Verify merchant_id in Kafka UI key column**
2. 📊 **Analyze aggregation accuracy** - Manually verify some merchant totals
3. 🔍 **Review performance metrics** - Identify bottlenecks
4. 📈 **Scale testing** - Try higher rates (500k, 1M msg/s)
5. 🚀 **Add more consumers** - Build downstream applications
6. 📉 **Add monitoring** - Prometheus/Grafana for production monitoring
7. 🔧 **Tune Kafka/Spark** - Optimize configurations based on results

---

**Ready to test high-throughput streaming at 200k msg/sec!** 🚀

Start with Phase 1 (1-minute test) to verify everything works, then proceed to Phase 2 (full 1-hour test).
