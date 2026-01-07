#!/bin/bash

# Parallel Java Producer Runner
# Runs multiple producer instances to maximize throughput

# Configuration
NUM_PROCESSES=${1:-4}        # Number of parallel processes (default: 4)
DURATION=${2:-60}             # Duration in seconds (default: 60)
THREADS_PER_PROCESS=${3:-8}   # Threads per process (default: 8)
BATCH_SIZE=${4:-1572864}      # Batch size in bytes (default: 1.5MB)
LINGER_MS=${5:-10}            # Linger time in ms (default: 10)

# Project root for logs (works from any directory)
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOG_DIR="$PROJECT_ROOT/logs/java"

# Kafka settings
BOOTSTRAP_SERVERS="localhost:9092,localhost:9093,localhost:9094"
TOPIC="transactions"
JAR_PATH="$PROJECT_ROOT/java/target/transaction-producer-1.0-SNAPSHOT.jar"

# JVM settings
JVM_HEAP="-Xms2g -Xmx4g"
JVM_GC="-XX:+UseG1GC -XX:MaxGCPauseMillis=20"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Parallel Java Producer Test${NC}"
echo -e "${GREEN}========================================${NC}"
echo -e "Processes:          ${YELLOW}${NUM_PROCESSES}${NC}"
echo -e "Threads/Process:    ${YELLOW}${THREADS_PER_PROCESS}${NC}"
echo -e "Total Threads:      ${YELLOW}$((NUM_PROCESSES * THREADS_PER_PROCESS))${NC}"
echo -e "Duration:           ${YELLOW}${DURATION}s${NC}"
echo -e "Batch Size:         ${YELLOW}${BATCH_SIZE} bytes${NC}"
echo -e "Linger:             ${YELLOW}${LINGER_MS}ms${NC}"
echo -e "${GREEN}========================================${NC}"

# Check if JAR exists
if [ ! -f "$JAR_PATH" ]; then
    echo -e "${RED}Error: JAR file not found at $JAR_PATH${NC}"
    echo "Run 'mvn clean package' first"
    exit 1
fi

# Array to store PIDs
PIDS=()

# Trap to kill all processes on Ctrl+C
trap 'echo -e "\n${YELLOW}Stopping all producers...${NC}"; for pid in "${PIDS[@]}"; do kill -TERM "$pid" 2>/dev/null; done; wait; echo -e "${GREEN}All producers stopped${NC}"; exit' INT TERM

# Start parallel producers
echo -e "\n${GREEN}Starting $NUM_PROCESSES producer processes...${NC}\n"

for i in $(seq 1 $NUM_PROCESSES); do
    LOG_FILE="$LOG_DIR/producer_${i}.log"
    mkdir -p "$LOG_DIR"

    echo -e "${GREEN}[Process $i]${NC} Starting with $THREADS_PER_PROCESS threads..."

    java $JVM_HEAP $JVM_GC -jar "$JAR_PATH" \
        --bootstrap-servers "$BOOTSTRAP_SERVERS" \
        --topic "$TOPIC" \
        --threads "$THREADS_PER_PROCESS" \
        --batch-size "$BATCH_SIZE" \
        --linger-ms "$LINGER_MS" \
        --duration "$DURATION" \
        > "$LOG_FILE" 2>&1 &

    PIDS+=($!)
    echo -e "${GREEN}[Process $i]${NC} Started with PID ${PIDS[$((i-1))]}"

    # Small delay between starts to avoid overwhelming Kafka
    sleep 0.5
done

echo -e "\n${GREEN}All $NUM_PROCESSES producers started!${NC}"
echo -e "${YELLOW}Monitoring progress (Ctrl+C to stop)...${NC}\n"

# Monitor progress
START_TIME=$(date +%s)

while true; do
    sleep 10

    CURRENT_TIME=$(date +%s)
    ELAPSED=$((CURRENT_TIME - START_TIME))

    # Check if all processes are still running
    RUNNING=0
    for pid in "${PIDS[@]}"; do
        if kill -0 "$pid" 2>/dev/null; then
            ((RUNNING++))
        fi
    done

    if [ $RUNNING -eq 0 ]; then
        echo -e "${YELLOW}All producers finished!${NC}"
        break
    fi

    echo -e "${GREEN}[${ELAPSED}s]${NC} $RUNNING/$NUM_PROCESSES producers still running..."

    # Extract and sum throughput from logs
    TOTAL_MESSAGES=0
    for i in $(seq 1 $NUM_PROCESSES); do
        LOG_FILE="$LOG_DIR/producer_${i}.log"
        if [ -f "$LOG_FILE" ]; then
            MESSAGES=$(grep "Messages Sent:" "$LOG_FILE" | tail -1 | sed 's/.*Messages Sent: \([0-9]*\).*/\1/')
            if [ -n "$MESSAGES" ] && [[ "$MESSAGES" =~ ^[0-9]+$ ]]; then
                TOTAL_MESSAGES=$((TOTAL_MESSAGES + MESSAGES))
            fi
        fi
    done

    if [ $TOTAL_MESSAGES -gt 0 ]; then
        AVG_THROUGHPUT=$((TOTAL_MESSAGES / ELAPSED))
        echo -e "${YELLOW}Total Messages:${NC} $TOTAL_MESSAGES | ${YELLOW}Avg Throughput:${NC} $AVG_THROUGHPUT msg/sec"
    fi
done

# Wait for all processes to finish
wait

# Calculate final statistics
echo -e "\n${GREEN}========================================${NC}"
echo -e "${GREEN}Final Statistics${NC}"
echo -e "${GREEN}========================================${NC}"

TOTAL_SENT=0
TOTAL_FAILED=0

for i in $(seq 1 $NUM_PROCESSES); do
    LOG_FILE="$LOG_DIR/producer_${i}.log"
    if [ -f "$LOG_FILE" ]; then
        # Extract numeric values after "Messages Sent:" and "Messages Failed:"
        SENT=$(grep "Messages Sent:" "$LOG_FILE" | tail -1 | sed 's/.*Messages Sent: \([0-9]*\).*/\1/')
        FAILED=$(grep "Messages Failed:" "$LOG_FILE" | tail -1 | sed 's/.*Messages Failed: \([0-9]*\).*/\1/')

        if [ -n "$SENT" ] && [[ "$SENT" =~ ^[0-9]+$ ]]; then
            TOTAL_SENT=$((TOTAL_SENT + SENT))
            echo -e "${GREEN}[Process $i]${NC} Sent: $SENT, Failed: ${FAILED:-0}"
        fi

        if [ -n "$FAILED" ] && [[ "$FAILED" =~ ^[0-9]+$ ]]; then
            TOTAL_FAILED=$((TOTAL_FAILED + FAILED))
        fi
    fi
done

FINAL_TIME=$(date +%s)
TOTAL_DURATION=$((FINAL_TIME - START_TIME))
AVG_THROUGHPUT=$((TOTAL_SENT / TOTAL_DURATION))

echo -e "${GREEN}========================================${NC}"
echo -e "${YELLOW}Total Messages Sent:${NC}    $TOTAL_SENT"
echo -e "${YELLOW}Total Messages Failed:${NC}  $TOTAL_FAILED"
echo -e "${YELLOW}Total Duration:${NC}         ${TOTAL_DURATION}s"
echo -e "${YELLOW}Average Throughput:${NC}     ${GREEN}${AVG_THROUGHPUT} msg/sec${NC}"
echo -e "${GREEN}========================================${NC}"

# Check if we reached 200k
if [ $AVG_THROUGHPUT -ge 200000 ]; then
    echo -e "${GREEN}🎉 SUCCESS! Reached 200k+ TPS target!${NC}"
else
    PERCENTAGE=$((AVG_THROUGHPUT * 100 / 200000))
    echo -e "${YELLOW}Reached ${PERCENTAGE}% of 200k TPS target${NC}"
fi
