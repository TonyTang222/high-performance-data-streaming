.PHONY: help setup docker-up docker-down docker-logs create-topics run-producer run-python-multi-producer build-java-producer run-java-parallel-producer run-spark run-spark-cluster stop-spark test clean

# Default target
.DEFAULT_GOAL := help

# Python interpreter
PYTHON := /opt/anaconda3/bin/python3

# Colors for output
GREEN  := \033[0;32m
YELLOW := \033[1;33m
NC     := \033[0m

help: ## Show this help message
	@echo "$(GREEN)High-Performance Data Streaming - Make Commands$(NC)"
	@echo ""
	@echo "$(YELLOW)Usage:$(NC)"
	@echo "  make <target>"
	@echo ""
	@echo "$(YELLOW)Available targets:$(NC)"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  $(GREEN)%-20s$(NC) %s\n", $$1, $$2}'
	@echo ""
	@echo "$(YELLOW)Quick Start:$(NC)"
	@echo "  1. make setup           # Install dependencies"
	@echo "  2. make docker-up       # Start Kafka cluster"
	@echo "  3. make create-topics   # Create Kafka topics"
	@echo "  4. make run-producer    # Start producing data"
	@echo "  5. make test            # Run integration test"

setup: ## Install Python dependencies
	@echo "$(GREEN)Installing Python dependencies...$(NC)"
	$(PYTHON) -m pip install -r requirements.txt
	@echo "$(GREEN)✓ Dependencies installed$(NC)"

docker-up: ## Start Kafka cluster (3 brokers)
	@echo "$(GREEN)Starting Kafka cluster...$(NC)"
	docker compose up -d
	@echo "$(YELLOW)Waiting for Kafka to be ready (30 seconds)...$(NC)"
	@sleep 30
	@echo "$(GREEN)✓ Kafka cluster started$(NC)"
	@docker ps | grep kafka

docker-down: ## Stop Kafka cluster
	@echo "$(YELLOW)Stopping Kafka cluster...$(NC)"
	docker compose down
	@echo "$(GREEN)✓ Kafka cluster stopped$(NC)"

docker-logs: ## Show Kafka cluster logs
	docker compose logs -f

create-topics: ## Create Kafka topics (transactions, aggregations)
	@echo "$(GREEN)Creating Kafka topics...$(NC)"
	@echo "  - transactions: 24 partitions, RF=2"
	$(PYTHON) scripts/create_topic.py transactions -p 24 -r 2
	@echo "  - transaction-aggregations: 12 partitions, RF=2"
	$(PYTHON) scripts/create_topic.py transaction-aggregations -p 12 -r 2
	@echo "$(GREEN)✓ Topics created$(NC)"

list-topics: ## List all Kafka topics
	$(PYTHON) scripts/create_topic.py --list

describe-topic: ## Describe a topic (usage: make describe-topic TOPIC=transactions)
	@if [ -z "$(TOPIC)" ]; then \
		echo "$(YELLOW)Usage: make describe-topic TOPIC=<topic-name>$(NC)"; \
		exit 1; \
	fi
	$(PYTHON) scripts/create_topic.py --describe $(TOPIC)

run-producer: ## Start transaction producer (usage: make run-producer RATE=10000 DURATION=60 PATTERN=steady)
	@echo "$(GREEN)Starting transaction producer...$(NC)"
	@if [ -z "$(RATE)" ]; then \
		echo "$(YELLOW)Usage: make run-producer RATE=<msg/sec> DURATION=<seconds> [PATTERN=steady|burst|random]$(NC)"; \
		echo "$(YELLOW)Examples:$(NC)"; \
		echo "  make run-producer RATE=10000 DURATION=60"; \
		echo "  make run-producer RATE=100000 DURATION=300 PATTERN=burst"; \
		echo ""; \
		echo "$(YELLOW)Running with defaults: 10k/sec for 60 seconds$(NC)"; \
		echo ""; \
	fi
	$(PYTHON) transaction_producer.py \
		--rate $(or $(RATE),10000) \
		--duration $(or $(DURATION),60) \
		--pattern $(or $(PATTERN),steady)

run-python-multi-producer: ## Run multiple Python producers (usage: make run-python-multi-producer PRODUCERS=4 RATE=50000 DURATION=60)
	@echo "$(GREEN)Starting multiple Python producers...$(NC)"
	@if [ ! -f "scripts/run_multiple_producers.sh" ]; then \
		echo "$(YELLOW)Error: scripts/run_multiple_producers.sh not found$(NC)"; \
		exit 1; \
	fi
	@chmod +x scripts/run_multiple_producers.sh
	./scripts/run_multiple_producers.sh \
		$(or $(PRODUCERS),8) \
		$(or $(RATE),20000) \
		$(or $(DURATION),60) \
		$(or $(THREADS),4)

build-java-producer: ## Build Java producer (Maven required)
	@echo "$(GREEN)Building Java producer...$(NC)"
	@if ! command -v mvn &> /dev/null; then \
		echo "$(YELLOW)Error: Maven not installed$(NC)"; \
		exit 1; \
	fi
	@export JAVA_HOME=$(/usr/libexec/java_home) && mvn -f java/pom.xml clean package
	@echo "$(GREEN)✓ Java producer built: java/target/transaction-producer-1.0-SNAPSHOT.jar$(NC)"

run-java-parallel-producer: ## Run parallel Java producers (usage: make run-java-parallel-producer PROCESSES=4 DURATION=60)
	@echo "$(GREEN)Starting parallel Java producers...$(NC)"
	@if [ ! -f "java/target/transaction-producer-1.0-SNAPSHOT.jar" ]; then \
		echo "$(YELLOW)Error: Java producer not built. Run 'make build-java-producer' first$(NC)"; \
		exit 1; \
	fi
	@if [ ! -f "java/run_parallel_producers.sh" ]; then \
		echo "$(YELLOW)Error: java/run_parallel_producers.sh not found$(NC)"; \
		exit 1; \
	fi
	@chmod +x java/run_parallel_producers.sh
	./java/run_parallel_producers.sh \
		$(or $(PROCESSES),4) \
		$(or $(DURATION),60) \
		$(or $(THREADS),8) \
		$(or $(BATCH_SIZE),1572864) \
		$(or $(LINGER_MS),10)

run-spark: ## Start Spark streaming consumer
	@echo "$(GREEN)Starting Spark streaming consumer...$(NC)"
	@echo "$(YELLOW)Running in local mode (application UI at http://localhost:4040)$(NC)"
	@docker exec -u root spark-master mkdir -p /tmp/ivy-cache 2>/dev/null || true
	@docker exec -u root spark-master chmod -R 777 /tmp/ivy-cache 2>/dev/null || true
	docker exec -d spark-master bash -c "nohup /opt/spark/bin/spark-submit \
		--master 'local[3]' \
		--driver-memory 1g \
		--conf spark.jars.ivy=/tmp/ivy-cache \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
		/opt/spark-apps/transaction_aggregation.py > /tmp/spark-streaming.log 2>&1 &"
	@echo "$(GREEN)Spark streaming job started in background$(NC)"
	@echo "$(YELLOW)Check logs: docker exec spark-master tail -f /tmp/spark-streaming.log$(NC)"

stop-spark: ## Stop Spark streaming consumer
	@echo "$(YELLOW)Stopping Spark streaming job...$(NC)"
	@docker exec spark-master pkill -f "spark-submit.*transaction_aggregation" || echo "No Spark job running"
	@echo "$(GREEN)Spark streaming job stopped$(NC)"

run-spark-cluster: ## Start Spark streaming consumer in cluster mode (usage: make run-spark-cluster EXECUTOR_MEM=1g DRIVER_MEM=1g)
	@echo "$(GREEN)Starting Spark streaming consumer in cluster mode...$(NC)"
	@echo "$(YELLOW)Note: Requires SPARK_WORKER_MEMORY ≥ 2G in docker-compose.yml$(NC)"
	@docker exec -u root spark-master mkdir -p /tmp/ivy-cache 2>/dev/null || true
	@docker exec -u root spark-master chmod -R 777 /tmp/ivy-cache 2>/dev/null || true
	docker exec spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		--deploy-mode client \
		--executor-memory $(or $(EXECUTOR_MEM),1g) \
		--driver-memory $(or $(DRIVER_MEM),1g) \
		--conf spark.jars.ivy=/tmp/ivy-cache \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
		/opt/spark-apps/transaction_aggregation.py

test: ## Run end-to-end integration test
	@echo "$(GREEN)Running end-to-end integration test...$(NC)"
	./test/test_pipeline.sh

check-config: ## Display current configuration
	@echo "$(GREEN)Current Configuration:$(NC)"
	$(PYTHON) config.py

clean: ## Clean logs and temporary files
	@echo "$(YELLOW)Cleaning temporary files...$(NC)"
	find . -name "*.log" -type f -delete
	find . -name "__pycache__" -type d -exec rm -rf {} + 2>/dev/null || true
	find . -name ".DS_Store" -type f -delete
	rm -rf spark-data/checkpoints/*
	@echo "$(GREEN)✓ Cleanup complete$(NC)"

docker-restart: docker-down docker-up ## Restart Kafka cluster

full-reset: docker-down clean docker-up create-topics ## Full environment reset

# Development targets
dev-producer: ## Run producer in development mode (10k msg/sec)
	@echo "$(YELLOW)Running producer in development mode...$(NC)"
	export PRODUCER_NUM_THREADS=4 && \
	export PRODUCER_BATCH_SIZE=65536 && \
	$(PYTHON) transaction_producer.py

# Monitoring targets
kafka-topics: ## Show Kafka topic details
	docker exec kafka-1 kafka-topics.sh \
		--bootstrap-server localhost:9092 \
		--list

kafka-consumer-groups: ## Show consumer group details
	docker exec kafka-1 kafka-consumer-groups.sh \
		--bootstrap-server localhost:9092 \
		--list

kafka-describe-group: ## Describe consumer group (usage: make kafka-describe-group GROUP=<group-id>)
	@if [ -z "$(GROUP)" ]; then \
		echo "$(YELLOW)Usage: make kafka-describe-group GROUP=<group-id>$(NC)"; \
		exit 1; \
	fi
	docker exec kafka-1 kafka-consumer-groups.sh \
		--bootstrap-server localhost:9092 \
		--describe \
		--group $(GROUP)
