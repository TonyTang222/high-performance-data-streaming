#!/bin/bash
#
# Run Multiple Transaction Producers in Parallel
# Tests combined throughput to reach 200k msg/sec target
#

set -e

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Configuration
PYTHON=/opt/anaconda3/bin/python3
# Get the script directory and project root
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
PRODUCER_SCRIPT="$PROJECT_ROOT/transaction_producer.py"

# Parse arguments
NUM_PRODUCERS=${1:-4}        # Default: 4 producers
RATE_PER_PRODUCER=${2:-50000} # Default: 50k msg/sec per producer
DURATION=${3:-10}             # Default: 10 seconds
THREADS_PER_PRODUCER=${4:-4}  # Default: 4 threads per producer

# Calculate total target
TOTAL_TARGET=$((NUM_PRODUCERS * RATE_PER_PRODUCER))

echo -e "${GREEN}==============================================================================${NC}"
echo -e "${GREEN}Multi-Producer Throughput Test${NC}"
echo -e "${GREEN}==============================================================================${NC}"
echo ""
echo -e "${YELLOW}Configuration:${NC}"
echo "  Number of Producers:     $NUM_PRODUCERS"
echo "  Rate per Producer:       $RATE_PER_PRODUCER msg/sec"
echo "  Threads per Producer:    $THREADS_PER_PRODUCER"
echo "  Duration:                $DURATION seconds"
echo "  Pattern:                 steady"
echo ""
echo -e "${GREEN}Target Combined Throughput: $TOTAL_TARGET msg/sec${NC}"
echo -e "${GREEN}==============================================================================${NC}"
echo ""

# Check if Kafka is running
echo -e "${YELLOW}Checking Kafka cluster...${NC}"
if ! docker ps | grep -q kafka-1; then
    echo -e "${RED}Error: Kafka cluster is not running!${NC}"
    echo "Please start it with: make docker-up"
    exit 1
fi
echo -e "${GREEN}✓ Kafka cluster is running${NC}"
echo ""

# Check if topic exists
echo -e "${YELLOW}Checking transactions topic...${NC}"
if ! docker exec kafka-1 kafka-topics --list --bootstrap-server kafka-1:29092 2>/dev/null | grep -q "^transactions$"; then
    echo -e "${YELLOW}Topic 'transactions' not found. Creating it...${NC}"
    $PYTHON "$SCRIPT_DIR/create_topic.py" transactions -p 24 -r 2
fi
echo -e "${GREEN}✓ Topic 'transactions' exists${NC}"
echo ""

# Get initial message count
echo -e "${YELLOW}Getting initial message count...${NC}"
INITIAL_COUNT=$(docker exec kafka-1 kafka-run-class kafka.tools.GetOffsetShell \
    --broker-list kafka-1:29092 --topic transactions 2>/dev/null | \
    awk -F':' 'BEGIN {total=0} {total+=$NF} END {print total}')
echo "  Initial messages in topic: $INITIAL_COUNT"
echo ""

# Start producers in background
echo -e "${GREEN}Starting $NUM_PRODUCERS producers...${NC}"
PIDS=()
# Use project root for logs (works from any directory)
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOG_DIR="$PROJECT_ROOT/logs/producers"
mkdir -p "$LOG_DIR"

START_TIME=$(date +%s)

for i in $(seq 1 $NUM_PRODUCERS); do
    LOG_FILE="$LOG_DIR/producer_${i}.log"
    echo -e "${YELLOW}  Starting Producer #$i (rate: $RATE_PER_PRODUCER msg/sec, threads: $THREADS_PER_PRODUCER)${NC}"

    $PYTHON $PRODUCER_SCRIPT \
        --rate $RATE_PER_PRODUCER \
        --duration $DURATION \
        --threads $THREADS_PER_PRODUCER \
        --pattern steady \
        --log-level WARNING \
        > "$LOG_FILE" 2>&1 &

    PIDS+=($!)
    sleep 0.5  # Small delay between starts
done

echo ""
echo -e "${GREEN}All producers started!${NC}"
echo -e "${YELLOW}PIDs: ${PIDS[@]}${NC}"
echo ""

# Monitor progress
echo -e "${YELLOW}Monitoring progress (duration: ${DURATION}s)...${NC}"
echo ""

# Wait for producers to finish
for i in $(seq 1 $DURATION); do
    RUNNING_COUNT=0
    for pid in "${PIDS[@]}"; do
        if kill -0 "$pid" 2>/dev/null; then
            ((RUNNING_COUNT++))
        fi
    done

    echo -ne "\r  Progress: ${i}/${DURATION}s | Running producers: ${RUNNING_COUNT}/${NUM_PRODUCERS}   "
    sleep 1
done

echo ""
echo ""

# Wait for all producers to complete
echo -e "${YELLOW}Waiting for all producers to complete...${NC}"
for pid in "${PIDS[@]}"; do
    wait "$pid" 2>/dev/null || true
done

END_TIME=$(date +%s)
ACTUAL_DURATION=$((END_TIME - START_TIME))

echo -e "${GREEN}✓ All producers completed${NC}"
echo ""

# Get final message count
echo -e "${YELLOW}Calculating results...${NC}"
sleep 2  # Give Kafka time to flush

FINAL_COUNT=$(docker exec kafka-1 kafka-run-class kafka.tools.GetOffsetShell \
    --broker-list kafka-1:29092 --topic transactions 2>/dev/null | \
    awk -F':' 'BEGIN {total=0} {total+=$NF} END {print total}')

MESSAGES_SENT=$((FINAL_COUNT - INITIAL_COUNT))
ACTUAL_THROUGHPUT=$((MESSAGES_SENT / ACTUAL_DURATION))

echo ""
echo -e "${GREEN}==============================================================================${NC}"
echo -e "${GREEN}Results${NC}"
echo -e "${GREEN}==============================================================================${NC}"
echo ""
echo "  Duration:                ${ACTUAL_DURATION} seconds"
echo "  Messages Sent:           $MESSAGES_SENT"
echo "  Target Throughput:       $TOTAL_TARGET msg/sec"
echo "  Actual Throughput:       $ACTUAL_THROUGHPUT msg/sec"
echo ""

# Calculate efficiency
EFFICIENCY=$(awk "BEGIN {printf \"%.1f\", ($ACTUAL_THROUGHPUT / $TOTAL_TARGET) * 100}")
if (( $(echo "$EFFICIENCY >= 90" | bc -l) )); then
    echo -e "  Efficiency:              ${GREEN}${EFFICIENCY}%${NC} ✓"
else
    echo -e "  Efficiency:              ${YELLOW}${EFFICIENCY}%${NC}"
fi

echo ""

# Show individual producer stats
echo -e "${YELLOW}Individual Producer Statistics:${NC}"
echo ""
for i in $(seq 1 $NUM_PRODUCERS); do
    LOG_FILE="$LOG_DIR/producer_${i}.log"
    if [ -f "$LOG_FILE" ]; then
        SENT=$(grep "Total Transactions Sent:" "$LOG_FILE" 2>/dev/null | tail -1 | awk '{print $4}' | tr -d ',')
        THROUGHPUT=$(grep "Average Throughput:" "$LOG_FILE" 2>/dev/null | tail -1 | awk '{print $3}' | tr -d ',')

        if [ -n "$SENT" ]; then
            printf "  Producer #%-2d:  %12s messages  |  %12s msg/sec\n" \
                $i "$SENT" "${THROUGHPUT%.*}"
        fi
    fi
done

echo ""
echo -e "${GREEN}==============================================================================${NC}"
echo ""

# Check if target reached
if [ $ACTUAL_THROUGHPUT -ge 200000 ]; then
    echo -e "${GREEN}🎉 SUCCESS! Reached 200k+ msg/sec throughput!${NC}"
elif [ $ACTUAL_THROUGHPUT -ge 180000 ]; then
    echo -e "${YELLOW}⚠️  Close! Achieved $ACTUAL_THROUGHPUT msg/sec (90%+ of 200k target)${NC}"
else
    echo -e "${YELLOW}ℹ️  Achieved $ACTUAL_THROUGHPUT msg/sec${NC}"
    echo -e "${YELLOW}   Try increasing NUM_PRODUCERS or RATE_PER_PRODUCER${NC}"
fi

echo ""
echo "Logs saved to: $LOG_DIR/"
echo ""
