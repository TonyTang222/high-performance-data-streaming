#!/bin/bash

#==============================================================================
# Complete Pipeline Test Script
# Tests the full streaming pipeline from topic creation to Spark processing
#==============================================================================

set -e  # Exit on any error

# Color codes
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo ""
echo "================================================================================"
echo "Streaming Pipeline Test - Full End-to-End"
echo "================================================================================"
echo ""

# Step 1: Start Kafka cluster
echo -e "${YELLOW}Step 1: Starting Kafka cluster...${NC}"
docker compose up -d kafka-1 kafka-2 kafka-3
echo -e "${GREEN}✓ Kafka containers started${NC}"
echo ""

# Step 2: Wait for Kafka to be ready
echo -e "${YELLOW}Step 2: Waiting for Kafka to be ready (20 seconds)...${NC}"
sleep 20
echo -e "${GREEN}✓ Kafka should be ready${NC}"
echo ""

# Step 3: Create topics with custom configuration
echo -e "${YELLOW}Step 3: Creating Kafka topics...${NC}"
echo "  - transactions: 24 partitions, RF=2"
/opt/anaconda3/bin/python3 ../scripts/create_topic.py transactions -p 24 -r 2 | grep -E "Creating|created|exists" || true
echo ""
echo "  - transaction-aggregations: 12 partitions, RF=2"
/opt/anaconda3/bin/python3 ../scripts/create_topic.py transaction-aggregations -p 12 -r 2 | grep -E "created|exists" || true
echo -e "${GREEN}✓ Topics created${NC}"
echo ""

# Step 4: Verify topics
echo -e "${YELLOW}Step 4: Verifying topic configuration...${NC}"
/opt/anaconda3/bin/python3 ../scripts/create_topic.py --describe transactions 2>&1 | grep -E "Topic Name:|Partitions:"
/opt/anaconda3/bin/python3 ../scripts/create_topic.py --describe transaction-aggregations 2>&1 | grep -E "Topic Name:|Partitions:"
echo -e "${GREEN}✓ Topics verified${NC}"
echo ""

# Step 5: Clean Spark checkpoints
echo -e "${YELLOW}Step 5: Cleaning Spark checkpoints...${NC}"
docker exec spark-master rm -rf /opt/spark-data/checkpoints/transaction-agg 2>/dev/null || true
echo -e "${GREEN}✓ Checkpoints cleaned${NC}"
echo ""

# Step 6: Start Spark streaming job in background
echo -e "${YELLOW}Step 6: Starting Spark streaming job...${NC}"
docker exec -d spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  /opt/spark-apps/transaction_aggregation.py
echo -e "${GREEN}✓ Spark job started in background (visible at http://localhost:8082)${NC}"
echo ""

# Step 7: Wait for Spark to initialize
echo -e "${YELLOW}Step 7: Waiting for Spark to initialize (15 seconds)...${NC}"
sleep 15
echo -e "${GREEN}✓ Spark should be initialized${NC}"
echo ""

# Step 8: Run producer
echo -e "${YELLOW}Step 8: Running transaction producer...${NC}"
echo "  - Rate: 50,000 transactions/second"
echo "  - Duration: 20 seconds"
echo ""
/opt/anaconda3/bin/python3 transaction_producer.py --rate 50000 --duration 20
echo ""
echo -e "${GREEN}✓ Producer finished${NC}"
echo ""

# Step 9: Wait for Spark to process
echo -e "${YELLOW}Step 9: Waiting for Spark to process data (10 seconds)...${NC}"
sleep 10
echo -e "${GREEN}✓ Processing time elapsed${NC}"
echo ""

# Step 10: Verify results in output topic
echo -e "${YELLOW}Step 10: Checking transaction-aggregations topic...${NC}"
echo ""
docker exec kafka-1 kafka-console-consumer \
  --bootstrap-server kafka-1:29092 \
  --topic transaction-aggregations \
  --from-beginning \
  --max-messages 5 \
  --timeout-ms 10000 2>&1 | grep -v "WARN" || echo "No messages found (this might indicate a problem)"
echo ""

# Step 11: Show summary
echo ""
echo "================================================================================"
echo -e "${GREEN}Pipeline Test Complete!${NC}"
echo "================================================================================"
echo ""
echo "To monitor Spark job:"
echo "  docker exec spark-master ps aux | grep transaction_aggregation"
echo ""
echo "To stop Spark job:"
echo "  docker exec spark-master pkill -f transaction_aggregation.py"
echo ""
echo "To view more messages from output topic:"
echo "  docker exec kafka-1 kafka-console-consumer \\"
echo "    --bootstrap-server kafka-1:29092 \\"
echo "    --topic transaction-aggregations \\"
echo "    --from-beginning \\"
echo "    --max-messages 10"
echo ""
