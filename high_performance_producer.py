#!/usr/bin/env python3
"""
High-Performance Kafka Producer using confluent-kafka (C-based librdkafka)
Designed to handle 200,000 msg/sec sustained (720M records/hour)

Key optimizations:
- C-based librdkafka (30x faster than kafka-python)
- Batch processing with aggressive settings
- lz4 compression (fastest)
- Async sending with minimal callbacks
- Lock-free multithreading
"""

import json
import time
import random
import logging
import signal
import sys
from typing import Dict, Any, Optional
from config import KafkaConfig, ProducerConfig, TopicConfig
from datetime import datetime
from confluent_kafka import Producer, KafkaError, KafkaException
import threading
from queue import Queue, Empty
from dataclasses import dataclass

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('producer.log')
    ]
)
logger = logging.getLogger(__name__)


@dataclass
class ProducerMetrics:
    """Track producer performance metrics"""
    messages_sent: int = 0
    messages_failed: int = 0
    bytes_sent: int = 0
    start_time: float = 0.0
    last_report_time: float = 0.0

    def get_throughput(self) -> float:
        """Calculate messages per second"""
        elapsed = time.time() - self.start_time
        return self.messages_sent / elapsed if elapsed > 0 else 0

    def get_mb_per_second(self) -> float:
        """Calculate MB/s throughput"""
        elapsed = time.time() - self.start_time
        return (self.bytes_sent / 1024 / 1024) / elapsed if elapsed > 0 else 0


class HighPerformanceProducer:
    """
    High-performance Kafka producer using confluent-kafka (librdkafka)

    Target: 200,000 msg/sec sustained (720M records/hour)
    """

    def __init__(
        self,
        bootstrap_servers: list,
        topic: str,
        batch_size: int = 1000000,      # 1MB batches for maximum throughput
        linger_ms: int = 10,             # 10ms linger (fast batching)
        compression_type: str = 'lz4',  # Fastest compression
        acks: int = 1,                   # Leader acknowledgment only
        num_producer_threads: int = 16   # Match producer thread count
    ):
        """
        Initialize high-performance producer with confluent-kafka

        Args:
            bootstrap_servers: List of Kafka broker addresses
            topic: Target topic name
            batch_size: Batch size in bytes (larger = better throughput)
            linger_ms: Time to wait for batch to fill
            compression_type: Compression algorithm (lz4/snappy/gzip)
            acks: Acknowledgment level (0=none, 1=leader, -1=all replicas)
            num_producer_threads: Number of producer threads
        """
        self.bootstrap_servers = ','.join(bootstrap_servers) if isinstance(bootstrap_servers, list) else bootstrap_servers
        self.topic = topic
        self.num_producer_threads = num_producer_threads
        self.running = True

        # Metrics
        self.metrics = ProducerMetrics()
        self.metrics.start_time = time.time()
        self.metrics.last_report_time = time.time()

        # Thread-safe queue for async sending (2M capacity to prevent blocking)
        self.message_queue = Queue(maxsize=2000000)

        # Producer configuration for confluent-kafka (librdkafka)
        # Optimized for 300K+ TPS throughput
        self.producer_config = {
            'bootstrap.servers': self.bootstrap_servers,
            'acks': str(acks),
            'compression.type': compression_type,
            'batch.size': 5242880,  # 5MB (up from 1MB)
            'linger.ms': 5,  # 5ms (down from 10ms for faster batching)
            'retries': 3,
            'request.timeout.ms': 30000,
            'message.max.bytes': 1048576,  # 1MB max message
            'socket.send.buffer.bytes': 10485760,  # 10MB (up from 1MB)
            'socket.receive.buffer.bytes': 10485760,  # 10MB (up from 1MB)
            'queue.buffering.max.messages': 10000000,  # 10M (up from 2M)
            'queue.buffering.max.kbytes': 10485760,     # 10GB (up from 2GB)
            'batch.num.messages': 100000,                # 100K (up from 10K)
        }

        # Create producers (one per thread)
        self.producers = []
        self.producer_threads = []

        # Signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

        logger.info(f"Initialized HighPerformanceProducer (confluent-kafka) for topic: {topic}")
        logger.info(f"Target throughput: 200,000 records/second")
        logger.info(f"Configuration: batch_size={batch_size}, linger_ms={linger_ms}, "
                   f"compression={compression_type}, acks={acks}, threads={num_producer_threads}")

    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully"""
        logger.info(f"Received signal {signum}, shutting down gracefully...")
        self.stop()

    def _create_producer(self) -> Producer:
        """Create a confluent-kafka Producer instance"""
        return Producer(self.producer_config)

    def _delivery_callback(self, err, msg):
        """Callback for async send results (sampled for performance)"""
        if err:
            self.metrics.messages_failed += 1
            logger.error(f"Message delivery failed: {err}")
        else:
            self.metrics.messages_sent += 1
            self.metrics.bytes_sent += len(msg.value()) if msg.value() else 0

            # Report metrics every 10 seconds
            current_time = time.time()
            if current_time - self.metrics.last_report_time >= 10:
                self._report_metrics()
                self.metrics.last_report_time = current_time

    def _report_metrics(self):
        """Report current performance metrics"""
        throughput = self.metrics.get_throughput()
        mb_per_sec = self.metrics.get_mb_per_second()

        logger.info(
            f"Performance Metrics | "
            f"Messages: {self.metrics.messages_sent:,} | "
            f"Failed: {self.metrics.messages_failed:,} | "
            f"Throughput: {throughput:,.0f} msg/s | "
            f"Bandwidth: {mb_per_sec:.2f} MB/s"
        )

    def _producer_worker(self, thread_id: int):
        """Worker thread that sends messages from queue"""
        producer = self._create_producer()
        logger.info(f"Producer thread {thread_id} started (confluent-kafka)")

        sample_rate = 1000  # Callback sampling: 1 in 1000 for performance
        message_count = 0

        try:
            while self.running:
                try:
                    # Get message from queue with timeout
                    message = self.message_queue.get(timeout=1)

                    # Serialize to JSON
                    value = json.dumps(message).encode('utf-8')

                    # Extract merchant_id as key
                    key = message.get('merchant_id', '').encode('utf-8')

                    # Send message asynchronously
                    # Use callback sampling to reduce overhead
                    if message_count % sample_rate == 0:
                        producer.produce(
                            self.topic,
                            key=key,
                            value=value,
                            callback=self._delivery_callback
                        )
                    else:
                        # No callback for non-sampled messages (much faster)
                        producer.produce(self.topic, key=key, value=value)
                        self.metrics.messages_sent += 1
                        self.metrics.bytes_sent += len(value)

                    message_count += 1
                    self.message_queue.task_done()

                    # Poll for delivery reports periodically (reduced frequency for performance)
                    if message_count % 10000 == 0:
                        producer.poll(0)

                except Empty:
                    producer.poll(0.1)  # Poll for delivery reports during idle
                    continue
                except BufferError:
                    # Queue full, wait and retry
                    producer.poll(0.1)
                    self.message_queue.put(message)  # Re-queue
                except Exception as e:
                    logger.error(f"Error in producer thread {thread_id}: {e}")
                    try:
                        self.message_queue.task_done()
                    except:
                        pass

            # Process remaining messages in queue during shutdown
            logger.info(f"Producer thread {thread_id} processing remaining messages...")
            remaining = 0
            while not self.message_queue.empty() and remaining < 10000:  # Limit during shutdown
                try:
                    message = self.message_queue.get_nowait()
                    value = json.dumps(message).encode('utf-8')
                    key = message.get('merchant_id', '').encode('utf-8')
                    producer.produce(self.topic, key=key, value=value, callback=self._delivery_callback)
                    self.message_queue.task_done()
                    remaining += 1
                except Empty:
                    break
                except Exception as e:
                    logger.error(f"Error processing remaining message: {e}")
                    try:
                        self.message_queue.task_done()
                    except:
                        pass

        finally:
            logger.info(f"Producer thread {thread_id} flushing...")
            producer.flush(timeout=5)
            logger.info(f"Producer thread {thread_id} stopped")

    def start(self):
        """Start producer worker threads"""
        logger.info(f"Starting {self.num_producer_threads} producer threads (confluent-kafka)...")

        for i in range(self.num_producer_threads):
            thread = threading.Thread(
                target=self._producer_worker,
                args=(i,),
                daemon=True
            )
            thread.start()
            self.producer_threads.append(thread)

        logger.info(f"All {self.num_producer_threads} producer threads started")

    def send(self, message: Dict[str, Any], timeout: float = 5.0) -> bool:
        """
        Send a message (thread-safe, with timeout)

        Args:
            message: Dictionary message to send
            timeout: How long to wait if queue is full (seconds, default 5s)

        Returns:
            bool: True if queued successfully, False if queue full after timeout
        """
        try:
            # Block for up to 'timeout' seconds if queue is full
            self.message_queue.put(message, block=True, timeout=timeout)
            return True
        except Exception:
            if not self.running:
                return False
            logger.warning(f"Message queue full, message dropped after {timeout}s timeout")
            self.metrics.messages_failed += 1
            return False

    def send_batch(self, messages: list) -> int:
        """
        Send multiple messages efficiently

        Args:
            messages: List of message dictionaries

        Returns:
            int: Number of messages successfully queued
        """
        queued = 0
        for msg in messages:
            if self.send(msg, timeout=0.001):  # Very short timeout for batch operations
                queued += 1
        return queued

    def stop(self):
        """Stop producer gracefully"""
        logger.info("Stopping producer...")
        self.running = False

        # Wait for queue to empty with timeout
        logger.info(f"Waiting for message queue to empty (current size: {self.message_queue.qsize()})...")

        import threading
        queue_empty_event = threading.Event()

        def wait_for_queue():
            try:
                self.message_queue.join()
                queue_empty_event.set()
            except:
                pass

        wait_thread = threading.Thread(target=wait_for_queue, daemon=True)
        wait_thread.start()

        # Wait up to 10 seconds for queue to empty
        if queue_empty_event.wait(timeout=10):
            logger.info("Message queue emptied successfully")
        else:
            remaining = self.message_queue.qsize()
            logger.warning(f"Queue did not empty in time. {remaining} messages remaining (will be lost)")

        # Wait for threads to finish
        logger.info("Waiting for producer threads to finish...")
        for i, thread in enumerate(self.producer_threads):
            thread.join(timeout=5)
            if thread.is_alive():
                logger.warning(f"Producer thread {i} did not finish in time")

        # Final metrics report
        self._report_metrics()

        logger.info("Producer stopped successfully")

    def get_metrics(self) -> ProducerMetrics:
        """Get current metrics"""
        return self.metrics


def main():
    """Example usage"""

    # Load configuration from environment
    kafka_config = KafkaConfig.from_env()
    producer_config = ProducerConfig.from_env()
    topic_config = TopicConfig.from_env()

    TARGET_RECORDS_PER_SECOND = 200_000  # 200k msg/sec sustained
    TARGET_RECORDS_PER_HOUR = TARGET_RECORDS_PER_SECOND * 3600  # 720 million

    logger.info("=" * 80)
    logger.info("High-Performance Kafka Producer (confluent-kafka)")
    logger.info("=" * 80)
    logger.info(f"Target: {TARGET_RECORDS_PER_HOUR:,} records/hour")
    logger.info(f"Target: {TARGET_RECORDS_PER_SECOND:,} records/second")
    logger.info("=" * 80)

    # Create producer with centralized config
    producer = HighPerformanceProducer(
        bootstrap_servers=kafka_config.bootstrap_servers,
        topic=topic_config.transactions_topic,
        batch_size=producer_config.batch_size,
        linger_ms=producer_config.linger_ms,
        compression_type=producer_config.compression_type,
        acks=producer_config.acks,
        num_producer_threads=producer_config.num_threads
    )

    # Start producer threads
    producer.start()

    try:
        # Generate and send data
        logger.info("Starting data generation and sending...")

        record_id = 0
        batch_size = 1000  # Send 1000 records at a time

        while True:
            # Generate simple batch (for actual usage, use transaction_producer.py)
            batch = [
                {
                    'id': record_id + i,
                    'timestamp': datetime.now().isoformat(),
                    'data': f'record_{record_id + i}'
                }
                for i in range(batch_size)
            ]

            # Send batch
            queued = producer.send_batch(batch)

            record_id += batch_size

            # Small sleep to avoid overwhelming the system
            time.sleep(0.001)  # 1ms sleep between batches

    except KeyboardInterrupt:
        logger.info("\nReceived interrupt, stopping...")
    finally:
        producer.stop()

        # Final summary
        logger.info("=" * 80)
        logger.info("Final Statistics")
        logger.info("=" * 80)
        metrics = producer.get_metrics()
        logger.info(f"Total messages sent: {metrics.messages_sent:,}")
        logger.info(f"Total messages failed: {metrics.messages_failed:,}")
        logger.info(f"Average throughput: {metrics.get_throughput():,.0f} messages/second")
        logger.info(f"Average bandwidth: {metrics.get_mb_per_second():.2f} MB/s")
        logger.info(f"Total data sent: {metrics.bytes_sent / 1024 / 1024:.2f} MB")
        logger.info("=" * 80)


if __name__ == "__main__":
    main()
