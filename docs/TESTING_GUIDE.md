# Application Testing Guide

Complete guide for testing the Spark Structured Streaming application with Kafka.

## Related Documentation

- **[README.md](../README.md#quick-start)** - Getting started guide
- **[HIGH_THROUGHPUT_STREAMING_TEST.md](HIGH_THROUGHPUT_STREAMING_TEST.md)** - Production performance test (200k msg/sec)
- **[README.md](../README.md#performance-tuning)** - Producer configuration and tuning

---

## Quick Start

```bash
# 1. Start infrastructure
docker compose up -d

# 2. Verify all services are running
docker compose ps

# 3. Submit Spark application
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  --conf spark.sql.shuffle.partitions=12 \
  --conf spark.driver.memory=2g \
  /opt/spark-apps/transaction_aggregation.py

# 4. In a new terminal, start transaction producer
/opt/anaconda3/bin/python3 transaction_producer.py --rate 1000 --duration 60
```

---

## Pre-requisites

### Required Services
- Docker and Docker Compose installed
- All containers running (3 Kafka brokers, 1 Spark master, 3 workers)
- Python 3 with required dependencies

### Check Infrastructure Status

```bash
# Verify all containers are healthy
docker compose ps

# Expected output: 10 containers (3 Kafka, 3 Spark workers, 1 master, 1 UI, 1 schema registry, 1 history server)
```

---

## Step-by-Step Testing

### Step 1: Verify Kafka Topics

```bash
# List all topics
docker exec kafka-1 kafka-topics --list --bootstrap-server kafka-1:29092

# Expected topics:
# - transactions (input)
# - transaction-aggregations (output)
# - __consumer_offsets (internal)
# - _schemas (internal)
```

### Step 2: Create Output Topic (if needed)

```bash
# Create transaction-aggregations topic
docker exec kafka-1 kafka-topics --create \
  --bootstrap-server kafka-1:29092 \
  --topic transaction-aggregations \
  --partitions 12 \
  --replication-factor 3 \
  --if-not-exists

# Verify topic creation
docker exec kafka-1 kafka-topics --describe \
  --bootstrap-server kafka-1:29092 \
  --topic transaction-aggregations
```

### Step 3: Submit Spark Application

**Cluster Mode (Recommended)**
```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  --conf spark.sql.shuffle.partitions=12 \
  --conf spark.driver.memory=2g \
  /opt/spark-apps/transaction_aggregation.py
```

Applications will be visible in the Spark Master UI at http://localhost:8082.

**Expected Output:**
```
2025-11-26 22:21:02,704 - __main__ - INFO - Transaction Aggregation Streaming Application
2025-11-26 22:21:02,704 - __main__ - INFO - Input Topic: transactions
2025-11-26 22:21:02,704 - __main__ - INFO - Output Topic: transaction-aggregations
2025-11-26 22:21:05,778 - __main__ - INFO - Spark session created successfully
2025-11-26 22:21:07,131 - __main__ - INFO - Kafka stream initialized
2025-11-26 22:21:08,345 - __main__ - INFO - All streaming queries started
2025-11-26 22:21:08,346 - __main__ - INFO - Press Ctrl+C to stop
```

### Step 4: Start Transaction Producer

**Open a NEW terminal window** and run:

```bash
# Run from project root: /Users/tonytang/high-performance-data-streaming

# Test with low rate (1,000 tps)
/opt/anaconda3/bin/python3 transaction_producer.py --rate 1000 --duration 60 --pattern steady

# Test with medium rate (10,000 tps)
/opt/anaconda3/bin/python3 transaction_producer.py --rate 10000 --duration 120 --pattern steady

# Test with high rate (100,000 tps)
/opt/anaconda3/bin/python3 transaction_producer.py --rate 100000 --duration 60 --pattern steady
```

**Expected Output:**
```
================================================================================
High-Performance Transaction Producer
================================================================================

Kafka Configuration:
  Bootstrap Servers: localhost:9092, localhost:9093, localhost:9094
  Topic: transactions

Production Parameters:
  Target Rate: 1,000 transactions/second
  Duration: 60 seconds
  Pattern: steady

Sample Transaction Format:
  transaction_id: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
  merchant_id: merchant_5
  amount: 123.45
  status: completed
```

### Step 5: Monitor Real-Time Aggregations

The Spark application outputs aggregations to the console. You should see:

```
-------------------------------------------
Batch: 2
-------------------------------------------
+-----------+------------+-----------------+
|merchant_id|total_amount|transaction_count|
+-----------+------------+-----------------+
|merchant_3  |1890183.81  |881              |
|merchant_2  |1960118.89  |864              |
|merchant_4  |1850753.67  |904              |
|merchant_1  |2073293.98  |890              |
|merchant_5  |2143674.83  |950              |
+-----------+------------+-----------------+
```

### Step 6: Verify Output in Kafka

**Open a THIRD terminal window** to monitor the output topic:

```bash
# Consume from beginning
docker exec kafka-1 kafka-console-consumer \
  --bootstrap-server kafka-1:29092 \
  --topic transaction-aggregations \
  --from-beginning \
  --property print.key=true \
  --property print.value=true

# Consume latest messages only
docker exec kafka-1 kafka-console-consumer \
  --bootstrap-server kafka-1:29092 \
  --topic transaction-aggregations \
  --property print.key=true \
  --property print.value=true
```

**Expected Output:**
```json
merchant_1	{"merchant_id":"merchant_1","total_amount":146087.43,"transaction_count":64}
merchant_2	{"merchant_id":"merchant_2","total_amount":150202.21,"transaction_count":52}
merchant_3	{"merchant_id":"merchant_3","total_amount":143696.8,"transaction_count":55}
merchant_4	{"merchant_id":"merchant_4","total_amount":140053.59,"transaction_count":70}
merchant_5	{"merchant_id":"merchant_5","total_amount":100422.81,"transaction_count":63}
```

---

## Monitoring & Validation

### Web UI Dashboards

| Service | URL | Purpose |
|---------|-----|---------|
| Spark Application UI | http://localhost:4040 | Monitor streaming job progress, batches |
| Spark Master UI | http://localhost:8082 | Cluster status, workers |
| Kafka UI | http://localhost:8080 | Browse topics, view messages |
| Spark History Server | http://localhost:18080 | Historical job details |

### Verification Commands

```bash
# 1. Count messages in input topic
docker exec kafka-1 kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list kafka-1:29092 \
  --topic transactions | awk -F ':' '{sum += $3} END {print "Total messages:", sum}'

# 2. Count messages in output topic
docker exec kafka-1 kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list kafka-1:29092 \
  --topic transaction-aggregations | awk -F ':' '{sum += $3} END {print "Total messages:", sum}'

# 3. Check Spark streaming query status
curl -s http://localhost:4040/api/v1/applications | jq '.[0] | {id, name, attempts: .attempts[0].duration}'

# 4. View checkpoint directory
docker exec spark-master ls -lah /opt/spark-data/checkpoints/transaction-agg/
```

---

## Test Scenarios

### Test 1: Basic Functionality
**Goal**: Verify application processes transactions correctly

```bash
# 1. Start Spark application (Terminal 1)
# See "Step 3: Submit Spark Application" above for the spark-submit command

# 2. Start producer with low rate (Terminal 2)
/opt/anaconda3/bin/python3 transaction_producer.py --rate 1000 --duration 30

# 3. Monitor output (Terminal 3)
docker exec kafka-1 kafka-console-consumer \
  --bootstrap-server kafka-1:29092 \
  --topic transaction-aggregations \
  --from-beginning
```

**Validation Checklist:**
- [ ] All 5 merchants appear in output (merchant_1 through merchant_5)
- [ ] Transaction counts are non-zero
- [ ] Total amounts are positive numbers
- [ ] Aggregations update in real-time
- [ ] Console shows batch processing every few seconds

---

### Test 2: High Throughput
**Goal**: Test application performance under load

```bash
# 1. Start Spark application (Terminal 1)
# See "Step 3: Submit Spark Application" above for the spark-submit command

# 2. Start producer with high rate (Terminal 2)
/opt/anaconda3/bin/python3 transaction_producer.py --rate 100000 --duration 60

# 3. Monitor Spark UI at http://localhost:4040
# Check for:
# - Processing rate
# - Input rate vs processing rate
# - Batch duration
```

**Validation Checklist:**
- [ ] Spark processes batches without excessive lag
- [ ] Processing time per batch < 10 seconds
- [ ] No errors in Spark logs
- [ ] Memory usage remains stable
- [ ] All 5 merchants continue to update

---

### Test 3: Fault Tolerance & State Recovery
**Goal**: Verify checkpoint and state recovery

```bash
# 1. Start Spark application and producer
# Use the spark-submit command from "Step 3" above, but run in background with &
# Example: docker exec spark-master /opt/spark/bin/spark-submit ... /opt/spark-apps/transaction_aggregation.py &

/opt/anaconda3/bin/python3 transaction_producer.py --rate 5000 --duration 120 &

# 2. Let it run for 30 seconds, then stop Spark (Ctrl+C)

# 3. Check aggregation values before stopping
docker exec kafka-1 kafka-console-consumer \
  --bootstrap-server kafka-1:29092 \
  --topic transaction-aggregations \
  --max-messages 5

# Note the transaction_count values

# 4. Restart Spark application
# Use the same spark-submit command from "Step 3" again

# 5. Verify counts continue from previous state (not reset to 0)
```

**Validation Checklist:**
- [ ] Checkpoint directory exists at `/opt/spark-data/checkpoints/transaction-agg/`
- [ ] After restart, counts continue from previous values
- [ ] No duplicate counting occurs
- [ ] State is preserved across restarts

---

### Test 4: Different Load Patterns

```bash
# Steady load
/opt/anaconda3/bin/python3 transaction_producer.py --rate 10000 --duration 120 --pattern steady

# Burst pattern (alternating high/low)
/opt/anaconda3/bin/python3 transaction_producer.py --rate 10000 --duration 120 --pattern burst

# Random pattern (variable rate)
/opt/anaconda3/bin/python3 transaction_producer.py --rate 10000 --duration 120 --pattern random
```

**Validation Checklist:**
- [ ] Spark handles rate variations smoothly
- [ ] Aggregations remain accurate under different patterns
- [ ] No batch failures during rate changes

---

## Validation Queries

### Manual Calculation Verification

```bash
# 1. Sample 100 messages from input topic
docker exec kafka-1 kafka-console-consumer \
  --bootstrap-server kafka-1:29092 \
  --topic transactions \
  --max-messages 100 \
  --from-beginning > sample_transactions.json

# 2. Calculate expected aggregations manually
cat sample_transactions.json | jq -r 'select(.status == "completed") | .merchant_id' | sort | uniq -c

# 3. Compare with Spark output
docker exec kafka-1 kafka-console-consumer \
  --bootstrap-server kafka-1:29092 \
  --topic transaction-aggregations \
  --max-messages 5
```

### Performance Metrics

```bash
# Check Spark streaming metrics
curl -s http://localhost:4040/api/v1/applications/$(curl -s http://localhost:4040/api/v1/applications | jq -r '.[0].id')/streaming/statistics | jq '{
  avgInputRate: .avgInputRate,
  avgProcessingTime: .avgProcessingTime,
  avgSchedulingDelay: .avgSchedulingDelay,
  numReceivers: .numReceivers
}'
```

---

## Troubleshooting

### Infrastructure Issues

#### Issue: "Connection could not be established"
**Solution:** Wait 30 seconds after startup for all brokers to be ready.

```bash
# Check if all brokers are healthy
docker compose ps | grep kafka
```

#### Issue: "Topic already exists"
**Solution:** Delete and recreate the topic.

```bash
# Delete topic
docker exec kafka-1 kafka-topics --delete \
  --bootstrap-server localhost:9092 \
  --topic topic-name

# Recreate
docker exec kafka-1 kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic topic-name \
  --partitions 3 \
  --replication-factor 3
```

#### Issue: Messages not being consumed
**Solution:** Check consumer group offset.

```bash
# Describe consumer group
docker exec kafka-1 kafka-consumer-groups --describe \
  --bootstrap-server localhost:9092 \
  --group your-group-id

# Reset offset to beginning
docker exec kafka-1 kafka-consumer-groups --reset-offsets \
  --bootstrap-server localhost:9092 \
  --group your-group-id \
  --topic your-topic \
  --to-earliest \
  --execute
```

#### Troubleshooting Commands

```bash
# Restart single service
docker compose restart kafka-1

# View full logs
docker compose logs --tail=100 kafka-1

# Check network connectivity
docker exec kafka-1 ping kafka-2

# Check disk space
docker exec kafka-1 df -h

# Check JVM memory
docker stats kafka-1 kafka-2 kafka-3
```

---

### Application Issues

#### Issue: Spark application fails to start

```bash
# Check if Ivy cache has permissions
docker exec -u root spark-master chmod -R 777 /home/spark/.ivy2

# Verify Spark master is accessible
docker exec spark-master nc -zv spark-master 7077

# Check logs
docker logs spark-master --tail 100
```

### Issue: No data appearing in output topic

```bash
# 1. Verify producer is sending data
docker exec kafka-1 kafka-console-consumer \
  --bootstrap-server kafka-1:29092 \
  --topic transactions \
  --max-messages 10

# 2. Check Spark is reading from Kafka
# Look for "Kafka stream initialized" in Spark logs

# 3. Verify filter isn't too restrictive
# ~90% of transactions should have status='completed'

# 4. Check for errors in Spark console output
```

### Issue: Aggregations not updating

```bash
# 1. Check if streaming query is active
curl -s http://localhost:4040/api/v1/applications/$(curl -s http://localhost:4040/api/v1/applications | jq -r '.[0].id')/streaming/batches | jq '.[0]'

# 2. Verify Kafka connectivity from Spark
docker exec spark-master nc -zv kafka-1 29092

# 3. Check checkpoint directory
docker exec spark-master ls -lah /opt/spark-data/checkpoints/transaction-agg/
```

### Issue: High processing lag

```bash
# 1. Increase parallelism
--conf spark.sql.shuffle.partitions=24

# 2. Increase memory
--conf spark.driver.memory=4g

# 3. Reduce maxOffsetsPerTrigger in application
# Edit transaction_aggregation.py line 106
.option("maxOffsetsPerTrigger", 50000)  # Reduce from 100000
```

---

## Cleanup

### Stop Spark Application
```bash
# Press Ctrl+C in the Spark terminal
# Or kill the process
docker exec spark-master pkill -f transaction_aggregation
```

### Stop Transaction Producer
```bash
# Press Ctrl+C in the producer terminal
```

### Clear Kafka Topics (Optional)
```bash
# Delete and recreate output topic
docker exec kafka-1 kafka-topics --delete \
  --bootstrap-server kafka-1:29092 \
  --topic transaction-aggregations

docker exec kafka-1 kafka-topics --create \
  --bootstrap-server kafka-1:29092 \
  --topic transaction-aggregations \
  --partitions 12 \
  --replication-factor 3
```

### Clear Checkpoint Directory (Optional)
```bash
# Remove checkpoint to start fresh
docker exec spark-master rm -rf /opt/spark-data/checkpoints/transaction-agg/
```

### Stop All Services
```bash
docker compose down

# To also remove volumes
docker compose down -v
```

---

## Expected Results

### Successful Test Output

**Producer Metrics:**
```
Final Statistics
================================================================================
Total Transactions Sent:    60,000
Total Failures:             0
Success Rate:               100.00%
Average Throughput:         1,000 transactions/second
Average Bandwidth:          0.42 MB/s
Total Data Sent:            25.20 MB
```

**Spark Console Output:**
```
+-----------+------------+-----------------+
|merchant_id|total_amount|transaction_count|
+-----------+------------+-----------------+
|merchant_1  |5168283.84  |2355             |
|merchant_2  |5098974.98  |2302             |
|merchant_3  |4890198.41  |2349             |
|merchant_4  |4986864.62  |2287             |
|merchant_5  |5389461.12  |2365             |
+-----------+------------+-----------------+
```

**Kafka Output Messages:**
```json
{"merchant_id":"merchant_1","total_amount":5168283.84,"transaction_count":2355}
{"merchant_id":"merchant_2","total_amount":5098974.98,"transaction_count":2302}
{"merchant_id":"merchant_3","total_amount":4890198.41,"transaction_count":2349}
{"merchant_id":"merchant_4","total_amount":4986864.62,"transaction_count":2287}
{"merchant_id":"merchant_5","total_amount":5389461.12,"transaction_count":2365}
```

---

## Advanced Testing

### Concurrent Producers

```bash
# Terminal 1: Producer 1
/opt/anaconda3/bin/python3 transaction_producer.py --rate 5000 --duration 60 &

# Terminal 2: Producer 2
/opt/anaconda3/bin/python3 transaction_producer.py --rate 5000 --duration 60 &

# Combined: 10,000 tps from 2 producers
```

### Custom Test Scenarios

```bash
# Simulate real-world pattern: business hours spike
# 8 AM - 5 PM: 50k tps, 5 PM - 8 AM: 5k tps
/opt/anaconda3/bin/python3 transaction_producer.py --rate 50000 --duration 540 &  # 9 hours
/opt/anaconda3/bin/python3 transaction_producer.py --rate 5000 --duration 900 &   # 15 hours
```

---

## Success Criteria

### Application Testing Success

Your application test is successful if:

1. ✅ All 5 merchants (merchant_1 through merchant_5) appear in output
2. ✅ Aggregations update in real-time (new batches every 5-10 seconds)
3. ✅ Transaction counts increase monotonically (never decrease)
4. ✅ Total amounts increase monotonically (never decrease)
5. ✅ No errors in Spark console output
6. ✅ Output messages written to `transaction-aggregations` topic
7. ✅ Spark UI shows active streaming query at http://localhost:4040
8. ✅ Checkpoint directory populated at `/opt/spark-data/checkpoints/transaction-agg/`
9. ✅ Application handles restarts gracefully (state preserved)
10. ✅ Producer achieves target throughput without failures

---

## Next Steps

Once testing is complete, you can:

1. **Scale up**: Test with higher rates (up to 200k tps as designed)
2. **Add windowing**: Modify to use time-based windows instead of global aggregation
3. **Add more metrics**: Calculate average transaction amount, min/max amounts
4. **Multiple aggregations**: Group by merchant + transaction_type or merchant + currency
5. **Join streams**: Join with merchant reference data for enrichment
6. **Add alerting**: Monitor for anomalies (sudden spikes, drops, or unusual merchants)

Happy testing! 🚀
