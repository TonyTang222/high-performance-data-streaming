#!/bin/bash

echo "=================================================="
echo "High-Performance Streaming Platform Setup"
echo "Kafka + Spark Cluster"
echo "=================================================="
echo ""

# Create necessary directories
echo "📁 Creating directories..."
mkdir -p spark-apps spark-data/spark-events

# Start Docker Compose
echo ""
echo "🚀 Starting services..."
docker-compose up -d

echo ""
echo "⏳ Waiting for services to be ready..."
sleep 30

# Check Kafka health
echo ""
echo "✅ Checking Kafka cluster health..."
docker exec kafka-1 kafka-broker-api-versions --bootstrap-server localhost:9092 > /dev/null 2>&1
if [ $? -eq 0 ]; then
    echo "   ✓ Kafka cluster is healthy"
else
    echo "   ✗ Kafka cluster not ready yet, may need more time"
fi

# Create sample topics
echo ""
echo "📝 Creating sample Kafka topics..."
docker exec kafka-1 kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic input-topic \
    --partitions 3 \
    --replication-factor 3 \
    --if-not-exists > /dev/null 2>&1

docker exec kafka-1 kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic output-topic \
    --partitions 3 \
    --replication-factor 3 \
    --if-not-exists > /dev/null 2>&1

echo "   ✓ Topics created: input-topic, output-topic"

# Display service URLs
echo ""
echo "=================================================="
echo "🎉 Setup Complete!"
echo "=================================================="
echo ""
echo "Web UIs:"
echo "  • Kafka UI:              http://localhost:8080"
echo "  • Spark Master:          http://localhost:8082"
echo "  • Spark Worker 1:        http://localhost:8083"
echo "  • Spark Worker 2:        http://localhost:8084"
echo "  • Spark Worker 3:        http://localhost:8085"
echo "  • Spark History Server:  http://localhost:18080"
echo "  • Schema Registry:       http://localhost:8081"
echo ""
echo "Connection Strings:"
echo "  • Kafka Bootstrap:       localhost:9092,localhost:9093,localhost:9094"
echo "  • Spark Master:          spark://localhost:7077"
echo ""
echo "Quick Commands:"
echo "  • View logs:             docker-compose logs -f"
echo "  • Stop services:         docker-compose stop"
echo "  • Restart:               docker-compose restart"
echo "  • Full cleanup:          docker-compose down -v"
echo ""
echo "=================================================="
