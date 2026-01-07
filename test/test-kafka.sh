#!/bin/bash

echo "=================================================="
echo "🧪 Testing Kafka Cluster"
echo "=================================================="
echo ""

# Test 1: List topics
echo "1️⃣  Listing all topics..."
docker exec kafka-1 kafka-topics --list --bootstrap-server localhost:9092
echo ""

# Test 2: Describe a topic
echo "2️⃣  Describing input-topic..."
docker exec kafka-1 kafka-topics --describe --bootstrap-server localhost:9092 --topic input-topic
echo ""

# Test 3: Check cluster info
echo "3️⃣  Checking cluster metadata..."
docker exec kafka-1 kafka-broker-api-versions --bootstrap-server localhost:9092 | head -5
echo ""

echo "=================================================="
echo "✅ Basic Kafka tests completed!"
echo ""
echo "🚀 Next: Test message production/consumption"
echo ""
echo "Terminal 1 - Start a consumer:"
echo "  docker exec -it kafka-1 kafka-console-consumer \\"
echo "    --bootstrap-server localhost:9092 \\"
echo "    --topic test-topic \\"
echo "    --from-beginning"
echo ""
echo "Terminal 2 - Send messages:"
echo "  docker exec -it kafka-1 kafka-console-producer \\"
echo "    --bootstrap-server localhost:9092 \\"
echo "    --topic test-topic"
echo ""
echo "=================================================="
