"""
Centralized configuration for High-Performance Data Streaming project.

This module provides dataclass-based configuration management with support for
environment variable overrides. All configuration values can be customized via
environment variables or by directly modifying the dataclass defaults.

Environment Variable Naming Convention:
- KafkaConfig: KAFKA_*
- ProducerConfig: PRODUCER_*
- TopicConfig: TOPIC_*
- TransactionDataConfig: TRANSACTION_*
"""

import os
from dataclasses import dataclass, field
from typing import List


@dataclass
class KafkaConfig:
    """Kafka cluster connection and default settings."""

    bootstrap_servers: List[str] = field(
        default_factory=lambda: ['localhost:9092', 'localhost:9093', 'localhost:9094']
    )
    default_partitions: int = 24
    default_replication_factor: int = 2
    connection_timeout_ms: int = 10000
    client_id: str = 'high-performance-streaming'

    @classmethod
    def from_env(cls) -> 'KafkaConfig':
        """Load configuration from environment variables.

        Environment Variables:
            KAFKA_BOOTSTRAP_SERVERS: Comma-separated list of brokers
            KAFKA_DEFAULT_PARTITIONS: Default partition count
            KAFKA_DEFAULT_REPLICATION_FACTOR: Default replication factor
            KAFKA_CONNECTION_TIMEOUT_MS: Connection timeout in milliseconds
            KAFKA_CLIENT_ID: Client identifier

        Returns:
            KafkaConfig instance with environment overrides applied
        """
        bootstrap_servers_env = os.getenv('KAFKA_BOOTSTRAP_SERVERS')
        bootstrap_servers = (
            bootstrap_servers_env.split(',')
            if bootstrap_servers_env
            else ['localhost:9092', 'localhost:9093', 'localhost:9094']
        )

        return cls(
            bootstrap_servers=bootstrap_servers,
            default_partitions=int(os.getenv('KAFKA_DEFAULT_PARTITIONS', '24')),
            default_replication_factor=int(os.getenv('KAFKA_DEFAULT_REPLICATION_FACTOR', '2')),
            connection_timeout_ms=int(os.getenv('KAFKA_CONNECTION_TIMEOUT_MS', '10000')),
            client_id=os.getenv('KAFKA_CLIENT_ID', 'high-performance-streaming')
        )


@dataclass
class ProducerConfig:
    """Kafka producer performance tuning settings."""

    batch_size: int = 1048576  # 1MB
    linger_ms: int = 10
    compression_type: str = 'lz4'
    acks: int = 1
    num_threads: int = 16
    message_queue_size: int = 2000000

    @classmethod
    def from_env(cls) -> 'ProducerConfig':
        """Load configuration from environment variables.

        Environment Variables:
            PRODUCER_BATCH_SIZE: Batch size in bytes
            PRODUCER_LINGER_MS: Linger time in milliseconds
            PRODUCER_COMPRESSION_TYPE: Compression algorithm (lz4, snappy, gzip, zstd)
            PRODUCER_ACKS: Acknowledgment mode (0, 1, -1/all)
            PRODUCER_NUM_THREADS: Number of producer threads
            PRODUCER_MESSAGE_QUEUE_SIZE: Internal message queue size

        Returns:
            ProducerConfig instance with environment overrides applied
        """
        return cls(
            batch_size=int(os.getenv('PRODUCER_BATCH_SIZE', '1048576')),
            linger_ms=int(os.getenv('PRODUCER_LINGER_MS', '10')),
            compression_type=os.getenv('PRODUCER_COMPRESSION_TYPE', 'lz4'),
            acks=int(os.getenv('PRODUCER_ACKS', '1')),
            num_threads=int(os.getenv('PRODUCER_NUM_THREADS', '16')),
            message_queue_size=int(os.getenv('PRODUCER_MESSAGE_QUEUE_SIZE', '2000000'))
        )


@dataclass
class TopicConfig:
    """Kafka topic names."""

    transactions_topic: str = 'transactions'
    aggregations_topic: str = 'transaction-aggregations'

    @classmethod
    def from_env(cls) -> 'TopicConfig':
        """Load configuration from environment variables.

        Environment Variables:
            TOPIC_TRANSACTIONS: Transactions topic name
            TOPIC_AGGREGATIONS: Aggregations topic name

        Returns:
            TopicConfig instance with environment overrides applied
        """
        return cls(
            transactions_topic=os.getenv('TOPIC_TRANSACTIONS', 'transactions'),
            aggregations_topic=os.getenv('TOPIC_AGGREGATIONS', 'transaction-aggregations')
        )


@dataclass
class TransactionDataConfig:
    """Transaction data generation settings."""

    num_accounts: int = 100000
    num_merchants: int = 10000
    currencies: List[str] = field(
        default_factory=lambda: ['USD', 'EUR', 'GBP', 'JPY', 'AUD']
    )

    @classmethod
    def from_env(cls) -> 'TransactionDataConfig':
        """Load configuration from environment variables.

        Environment Variables:
            TRANSACTION_NUM_ACCOUNTS: Number of unique account IDs
            TRANSACTION_NUM_MERCHANTS: Number of unique merchant IDs
            TRANSACTION_CURRENCIES: Comma-separated list of currency codes

        Returns:
            TransactionDataConfig instance with environment overrides applied
        """
        currencies_env = os.getenv('TRANSACTION_CURRENCIES')
        currencies = (
            currencies_env.split(',')
            if currencies_env
            else ['USD', 'EUR', 'GBP', 'JPY', 'AUD']
        )

        return cls(
            num_accounts=int(os.getenv('TRANSACTION_NUM_ACCOUNTS', '100000')),
            num_merchants=int(os.getenv('TRANSACTION_NUM_MERCHANTS', '10000')),
            currencies=currencies
        )


# Singleton instances for easy import
kafka_config = KafkaConfig.from_env()
producer_config = ProducerConfig.from_env()
topic_config = TopicConfig.from_env()
transaction_data_config = TransactionDataConfig.from_env()


if __name__ == '__main__':
    """Print current configuration when run as a script."""
    print("=== Kafka Configuration ===")
    print(f"Bootstrap Servers: {kafka_config.bootstrap_servers}")
    print(f"Default Partitions: {kafka_config.default_partitions}")
    print(f"Default Replication Factor: {kafka_config.default_replication_factor}")
    print(f"Connection Timeout: {kafka_config.connection_timeout_ms}ms")
    print(f"Client ID: {kafka_config.client_id}")

    print("\n=== Producer Configuration ===")
    print(f"Batch Size: {producer_config.batch_size} bytes ({producer_config.batch_size // 1024}KB)")
    print(f"Linger Time: {producer_config.linger_ms}ms")
    print(f"Compression: {producer_config.compression_type}")
    print(f"Acks: {producer_config.acks}")
    print(f"Threads: {producer_config.num_threads}")
    print(f"Queue Size: {producer_config.message_queue_size:,}")

    print("\n=== Topic Configuration ===")
    print(f"Transactions Topic: {topic_config.transactions_topic}")
    print(f"Aggregations Topic: {topic_config.aggregations_topic}")

    print("\n=== Transaction Data Configuration ===")
    print(f"Accounts: {transaction_data_config.num_accounts:,}")
    print(f"Merchants: {transaction_data_config.num_merchants:,}")
    print(f"Currencies: {', '.join(transaction_data_config.currencies)}")
