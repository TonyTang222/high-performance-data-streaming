#!/usr/bin/env python3
"""
Transaction Records Producer for Kafka
Generates and produces realistic financial transaction records at high throughput
"""

import uuid
import random
import time
import logging
import argparse
import sys
from datetime import datetime, timedelta
from typing import Dict, Any, List
from dataclasses import dataclass
from high_performance_producer import HighPerformanceProducer
from config import KafkaConfig, ProducerConfig, TopicConfig, TransactionDataConfig

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@dataclass
class TransactionConfig:
    """Configuration for transaction generation"""
    num_accounts: int = None
    num_merchants: int = None
    currencies: List[str] = None
    transaction_weights: Dict[str, float] = None

    def __post_init__(self):
        # Load defaults from centralized config if not provided
        data_config = TransactionDataConfig.from_env()

        if self.num_accounts is None:
            self.num_accounts = data_config.num_accounts
        if self.num_merchants is None:
            self.num_merchants = data_config.num_merchants
        if self.currencies is None:
            self.currencies = data_config.currencies

        if self.transaction_weights is None:
            self.transaction_weights = {
                'debit': 0.40,      # 40%
                'credit': 0.30,     # 30%
                'transfer': 0.20,   # 20%
                'payment': 0.10     # 10%
            }


class TransactionGenerator:
    """
    Generate realistic financial transaction records

    Transaction Schema:
    {
        'transaction_id': str,      # UUID
        'timestamp': str,           # ISO 8601 format
        'account_id': str,          # Account identifier
        'transaction_type': str,    # 'debit', 'credit', 'transfer', 'payment'
        'amount': float,            # Transaction amount
        'currency': str,            # Currency code
        'merchant_id': str,         # Merchant/counterparty ID
        'status': str,              # 'pending', 'completed', 'failed'
        'metadata': dict            # Additional details
    }
    """

    def __init__(self, config: TransactionConfig = None):
        """
        Initialize transaction generator

        Args:
            config: TransactionConfig object with generation parameters
        """
        self.config = config or TransactionConfig()
        self.transaction_counter = 0

        logger.info(f"Initialized TransactionGenerator")
        logger.info(f"Accounts: {self.config.num_accounts:,}")
        logger.info(f"Merchants: {self.config.num_merchants:,}")
        logger.info(f"Currencies: {self.config.currencies}")

    def _generate_transaction_id(self) -> str:
        """Generate unique transaction ID"""
        return str(uuid.uuid4())

    def _select_transaction_type(self) -> str:
        """Select transaction type based on configured weights"""
        types = list(self.config.transaction_weights.keys())
        weights = list(self.config.transaction_weights.values())
        return random.choices(types, weights=weights, k=1)[0]

    def _generate_amount(self, transaction_type: str) -> float:
        """
        Generate realistic amount based on transaction type

        Ranges:
        - debit: $1 - $500
        - credit: $10 - $10,000
        - transfer: $50 - $5,000
        - payment: $5 - $1,000
        """
        ranges = {
            'debit': (1, 500),
            'credit': (10, 10000),
            'transfer': (50, 5000),
            'payment': (5, 1000)
        }

        min_amt, max_amt = ranges.get(transaction_type, (1, 1000))
        amount = random.uniform(min_amt, max_amt)
        return round(amount, 2)

    def _generate_status(self) -> str:
        """
        Generate transaction status

        Distribution:
        - completed: 90%
        - pending: 8%
        - failed: 2%
        """
        rand = random.random()
        if rand < 0.90:
            return 'completed'
        elif rand < 0.98:
            return 'pending'
        else:
            return 'failed'

    def _generate_metadata(self, transaction_type: str) -> dict:
        """Generate metadata based on transaction type"""
        base_metadata = {
            'channel': random.choice(['mobile', 'web', 'atm', 'pos']),
            'device_id': f"device_{random.randint(1, 100000)}",
            'ip_address': f"{random.randint(1, 255)}.{random.randint(1, 255)}.{random.randint(1, 255)}.{random.randint(1, 255)}"
        }

        if transaction_type == 'transfer':
            base_metadata['destination_account'] = f"acc_{random.randint(1, self.config.num_accounts):08d}"

        if transaction_type == 'payment':
            base_metadata['payment_method'] = random.choice(['card', 'bank_transfer', 'digital_wallet'])

        return base_metadata

    def generate_transaction(self, sequence_id: int = None) -> Dict[str, Any]:
        """
        Generate a single transaction record

        Args:
            sequence_id: Optional sequence identifier

        Returns:
            Dictionary containing transaction data
        """
        if sequence_id is None:
            sequence_id = self.transaction_counter
            self.transaction_counter += 1

        transaction_type = self._select_transaction_type()
        amount = self._generate_amount(transaction_type)
        status = self._generate_status()

        transaction = {
            'transaction_id': self._generate_transaction_id(),
            'timestamp': datetime.now().isoformat(),
            'account_id': f"acc_{random.randint(1, self.config.num_accounts):08d}",
            'transaction_type': transaction_type,
            'amount': amount,
            'currency': random.choice(self.config.currencies),
            'merchant_id': f"merch_{str(random.randint(1, self.config.num_merchants)).zfill(6)}",
            'status': status,
            'metadata': self._generate_metadata(transaction_type)
        }

        return transaction

    def generate_batch(self, batch_size: int, start_id: int = 0) -> List[Dict[str, Any]]:
        """
        Generate a batch of transaction records

        Args:
            batch_size: Number of transactions to generate
            start_id: Starting sequence ID

        Returns:
            List of transaction dictionaries
        """
        return [
            self.generate_transaction(start_id + i)
            for i in range(batch_size)
        ]


class TransactionProducer:
    """
    High-performance transaction producer using Kafka

    Wraps HighPerformanceProducer and adds transaction-specific functionality
    """

    def __init__(
        self,
        bootstrap_servers: List[str],
        topic: str,
        config: TransactionConfig = None,
        producer_threads: int = 4
    ):
        """
        Initialize transaction producer

        Args:
            bootstrap_servers: List of Kafka broker addresses
            topic: Kafka topic name
            config: TransactionConfig for generation parameters
            producer_threads: Number of producer threads
        """
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.config = config or TransactionConfig()

        # Initialize transaction generator
        self.generator = TransactionGenerator(self.config)

        # Initialize high-performance producer
        self.producer = HighPerformanceProducer(
            bootstrap_servers=bootstrap_servers,
            topic=topic,
            batch_size=1048576,         # 1MB batches (optimized for 200K TPS)
            linger_ms=10,               # 10ms linger (faster batching, lower latency)
            compression_type='lz4',     # lz4 compression (faster than snappy)
            acks=1,                     # Leader acknowledgment
            num_producer_threads=producer_threads
        )

        logger.info(f"Initialized TransactionProducer for topic: {topic}")
        logger.info(f"Producer threads: {producer_threads}")
        logger.info(f"Serialization: JSON")

    def start(self):
        """Start producer threads"""
        self.producer.start()
        logger.info("Transaction producer started")

    def send_transaction(self, transaction: Dict[str, Any] = None) -> bool:
        """
        Send a single transaction

        Args:
            transaction: Transaction dict (if None, generates new one)

        Returns:
            bool: True if queued successfully
        """
        if transaction is None:
            transaction = self.generator.generate_transaction()

        return self.producer.send(transaction)

    def send_batch(self, batch_size: int) -> int:
        """
        Generate and send a batch of transactions

        Args:
            batch_size: Number of transactions to generate and send

        Returns:
            int: Number of transactions successfully queued
        """
        batch = self.generator.generate_batch(batch_size)
        return self.producer.send_batch(batch)

    def produce_continuous(
        self,
        target_rate: int = 200000,
        duration_seconds: int = None,
        pattern: str = 'steady'
    ):
        """
        Produce transactions continuously at maximum speed (rate limiting removed)

        Args:
            target_rate: Ignored - runs at maximum speed
            duration_seconds: How long to run (None = infinite)
            pattern: Ignored - always runs at full speed
        """
        logger.info(f"Starting continuous production")
        logger.info(f"Running at MAXIMUM SPEED (rate limiting removed)")
        logger.info(f"Duration: {duration_seconds or 'infinite'} seconds")

        start_time = time.time()
        batch_size = 10000  # Increased from 1000 for better throughput

        try:
            while True:
                # Send batch at full speed (no sleep)
                self.send_batch(batch_size)

                # Check duration
                if duration_seconds and (time.time() - start_time) >= duration_seconds:
                    logger.info(f"Reached target duration of {duration_seconds} seconds")
                    break

        except KeyboardInterrupt:
            logger.info("Received interrupt signal")

    def _get_rate_for_pattern(self, pattern: str, base_rate: int, elapsed_time: float) -> int:
        """Calculate current rate based on load pattern"""
        if pattern == 'steady':
            return base_rate

        elif pattern == 'burst':
            # Alternate between high and low periods every 60 seconds
            cycle_time = elapsed_time % 120
            if cycle_time < 60:
                return int(base_rate * 1.5)  # 50% higher
            else:
                return int(base_rate * 0.5)  # 50% lower

        elif pattern == 'random':
            # Random variation with normal distribution
            import numpy as np
            std_dev = base_rate * 0.15  # 15% standard deviation
            return max(0, int(np.random.normal(base_rate, std_dev)))

        else:
            logger.warning(f"Unknown pattern '{pattern}', using steady")
            return base_rate

    def stop(self):
        """Stop producer gracefully"""
        logger.info("Stopping transaction producer...")
        self.producer.stop()
        logger.info("Transaction producer stopped")

    def get_metrics(self):
        """Get producer metrics"""
        return self.producer.get_metrics()


def main():
    """Command-line interface for transaction producer"""
    parser = argparse.ArgumentParser(
        description='High-Performance Transaction Producer for Kafka',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Produce 200k transactions/second for 1 hour with steady load
  %(prog)s --rate 200000 --duration 3600 --pattern steady

  # Produce with burst pattern
  %(prog)s --rate 200000 --duration 1800 --pattern burst

  # Produce to custom Kafka brokers
  %(prog)s --bootstrap-servers localhost:9092,localhost:9093 --rate 100000

  # Custom transaction configuration
  %(prog)s --rate 100000 --accounts 500000 --merchants 50000
        """
    )

    # Kafka configuration
    parser.add_argument(
        '-b', '--bootstrap-servers',
        default='localhost:9092,localhost:9093,localhost:9094',
        help='Comma-separated list of Kafka bootstrap servers (default: localhost:9092,9093,9094)'
    )

    parser.add_argument(
        '-t', '--topic',
        default='transactions',
        help='Kafka topic name (default: transactions)'
    )

    # Production parameters
    parser.add_argument(
        '-r', '--rate',
        type=int,
        default=10000,
        help='Target transactions per second (default: 10000)'
    )

    parser.add_argument(
        '-d', '--duration',
        type=int,
        default=None,
        help='Duration in seconds (default: run indefinitely)'
    )

    parser.add_argument(
        '-p', '--pattern',
        choices=['steady', 'burst', 'random'],
        default='steady',
        help='Load pattern: steady (constant), burst (alternating high/low), random (variable) (default: steady)'
    )

    # Producer configuration
    parser.add_argument(
        '--threads',
        type=int,
        default=16,
        help='Number of producer threads (default: 16, optimized for 200K TPS)'
    )

    # Transaction configuration
    parser.add_argument(
        '--accounts',
        type=int,
        default=100000,
        help='Number of simulated accounts (default: 100000)'
    )

    parser.add_argument(
        '--merchants',
        type=int,
        default=10000,
        help='Number of simulated merchants (default: 10000)'
    )

    parser.add_argument(
        '--currencies',
        default='USD,EUR,GBP,JPY,AUD',
        help='Comma-separated list of currencies (default: USD,EUR,GBP,JPY,AUD)'
    )

    # Logging
    parser.add_argument(
        '--log-level',
        choices=['DEBUG', 'INFO', 'WARNING', 'ERROR'],
        default='INFO',
        help='Logging level (default: INFO)'
    )

    args = parser.parse_args()

    # Set log level
    logging.getLogger().setLevel(getattr(logging, args.log_level))

    # Parse bootstrap servers
    bootstrap_servers = args.bootstrap_servers.split(',')

    # Parse currencies
    currencies = args.currencies.split(',')

    # Print configuration
    print("\n" + "=" * 80)
    print("High-Performance Transaction Producer")
    print("=" * 80)
    print(f"\nKafka Configuration:")
    print(f"  Bootstrap Servers: {', '.join(bootstrap_servers)}")
    print(f"  Topic: {args.topic}")
    print(f"\nProduction Parameters:")
    print(f"  Target Rate: {args.rate:,} transactions/second")
    print(f"  Duration: {args.duration or 'infinite'} seconds")
    print(f"  Pattern: {args.pattern}")
    print(f"  Producer Threads: {args.threads}")
    print(f"  Serialization: JSON")
    print(f"\nTransaction Configuration:")
    print(f"  Accounts: {args.accounts:,}")
    print(f"  Merchants: {args.merchants:,}")
    print(f"  Currencies: {', '.join(currencies)}")
    print("=" * 80)
    print()

    # Create transaction configuration
    config = TransactionConfig(
        num_accounts=args.accounts,
        num_merchants=args.merchants,
        currencies=currencies
    )

    # Create producer
    try:
        producer = TransactionProducer(
            bootstrap_servers=bootstrap_servers,
            topic=args.topic,
            config=config,
            producer_threads=args.threads
        )

        # Start producer
        producer.start()

        # Show sample transaction
        sample = producer.generator.generate_transaction()
        logger.info("Sample Transaction Format:")
        logger.info("-" * 80)
        for key, value in sample.items():
            logger.info(f"  {key}: {value}")
        logger.info("-" * 80)
        logger.info("")

        # Produce transactions
        logger.info("Starting transaction production...")
        logger.info("Press Ctrl+C to stop")
        logger.info("")

        producer.produce_continuous(
            target_rate=args.rate,
            duration_seconds=args.duration,
            pattern=args.pattern
        )

    except KeyboardInterrupt:
        logger.info("\n\nReceived interrupt signal, stopping...")

    except Exception as e:
        logger.error(f"\nError: {e}", exc_info=True)
        sys.exit(1)

    finally:
        # Stop producer
        if 'producer' in locals():
            producer.stop()

            # Display final statistics
            print("\n" + "=" * 80)
            print("Final Statistics")
            print("=" * 80)
            metrics = producer.get_metrics()
            print(f"Total Transactions Sent:    {metrics.messages_sent:,}")
            print(f"Total Failures:             {metrics.messages_failed:,}")
            print(f"Success Rate:               {(metrics.messages_sent / (metrics.messages_sent + metrics.messages_failed) * 100) if (metrics.messages_sent + metrics.messages_failed) > 0 else 0:.2f}%")
            print(f"Average Throughput:         {metrics.get_throughput():,.0f} transactions/second")
            print(f"Average Bandwidth:          {metrics.get_mb_per_second():.2f} MB/s")
            print(f"Total Data Sent:            {metrics.bytes_sent / 1024 / 1024:.2f} MB")

            # Calculate expected vs actual
            if args.duration:
                expected = args.rate * args.duration
                actual = metrics.messages_sent
                efficiency = (actual / expected * 100) if expected > 0 else 0
                print(f"\nExpected Transactions:      {expected:,}")
                print(f"Actual Transactions:        {actual:,}")
                print(f"Efficiency:                 {efficiency:.2f}%")

            print("=" * 80)
            print()

        # Force exit to ensure all threads are cleaned up
        sys.exit(0)


if __name__ == "__main__":
    main()
