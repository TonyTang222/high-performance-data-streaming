#!/usr/bin/env python3
"""
Kafka Topic Management Tool (Python)
Create, list, describe, and delete Kafka topics
"""

import sys
import os
import argparse
import logging
import time
from datetime import datetime
from kafka.admin import KafkaAdminClient, NewTopic, ConfigResource, ConfigResourceType
from kafka.errors import TopicAlreadyExistsError, UnknownTopicOrPartitionError, KafkaError

# Add parent directory to path to import config from project root
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from config import KafkaConfig

# Load configuration
kafka_config = KafkaConfig.from_env()
BOOTSTRAP_SERVERS = kafka_config.bootstrap_servers
DEFAULT_PARTITIONS = kafka_config.default_partitions
DEFAULT_REPLICATION_FACTOR = kafka_config.default_replication_factor

# Configure logging
def setup_logging(log_level='INFO', log_file=None):
    """
    Setup logging configuration

    Args:
        log_level (str): Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        log_file (str): Optional log file path
    """
    log_format = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    handlers = [logging.StreamHandler(sys.stdout)]

    if log_file:
        handlers.append(logging.FileHandler(log_file))

    logging.basicConfig(
        level=getattr(logging, log_level.upper()),
        format=log_format,
        handlers=handlers
    )

    return logging.getLogger(__name__)

# Initialize logger
logger = setup_logging()


class KafkaTopicManager:
    """Manage Kafka topics"""

    def __init__(self, bootstrap_servers=BOOTSTRAP_SERVERS, log_level='INFO'):
        """Initialize Kafka admin client"""
        self.bootstrap_servers = bootstrap_servers
        self.admin_client = None
        self.logger = logging.getLogger(f"{__name__}.{self.__class__.__name__}")
        self.logger.setLevel(getattr(logging, log_level.upper()))
        self.logger.info(f"Initialized KafkaTopicManager with servers: {bootstrap_servers}")

    def connect(self):
        """Connect to Kafka cluster"""
        self.logger.info(f"Attempting to connect to Kafka cluster: {self.bootstrap_servers}")
        try:
            self.admin_client = KafkaAdminClient(
                bootstrap_servers=self.bootstrap_servers,
                client_id='topic-manager',
                request_timeout_ms=10000,
                api_version_auto_timeout_ms=5000
            )
            self.logger.info("✅ Successfully connected to Kafka cluster")
            return True
        except Exception as e:
            self.logger.error(f"❌ Failed to connect to Kafka cluster: {type(e).__name__}: {e}")
            self.logger.debug(f"Connection error details: {e}", exc_info=True)
            print(f"❌ Failed to connect to Kafka: {e}")
            return False

    def close(self):
        """Close admin client connection"""
        if self.admin_client:
            self.logger.info("Closing Kafka admin client connection")
            self.admin_client.close()
            self.logger.debug("Admin client connection closed")

    def create_topic(self, topic_name, partitions=DEFAULT_PARTITIONS,
                     replication_factor=DEFAULT_REPLICATION_FACTOR,
                     config=None):
        """
        Create a Kafka topic with custom configuration

        Args:
            topic_name (str): Name of the topic
            partitions (int): Number of partitions (default: 3)
            replication_factor (int): Replication factor (default: 3)
            config (dict): Optional topic configurations

        Returns:
            bool: True if successful, False otherwise
        """
        self.logger.info(f"Starting topic creation: {topic_name}")
        self.logger.debug(f"Parameters: partitions={partitions}, replication_factor={replication_factor}, config={config}")

        if not self.connect():
            self.logger.error("Failed to connect to Kafka, aborting topic creation")
            return False

        try:
            # Validate inputs
            self.logger.debug(f"Validating input parameters for topic: {topic_name}")
            if partitions < 1:
                error_msg = "Partitions must be at least 1"
                self.logger.error(f"Validation failed: {error_msg}")
                print(f"❌ {error_msg}")
                return False

            if replication_factor < 1 or replication_factor > 3:
                error_msg = "Replication factor must be between 1 and 3"
                self.logger.error(f"Validation failed: {error_msg}")
                print(f"❌ {error_msg}")
                return False

            self.logger.info(f"Input validation passed for topic: {topic_name}")

            # Create topic configuration
            topic_config = config or {}
            self.logger.debug(f"Topic config: {topic_config}")

            new_topic = NewTopic(
                name=topic_name,
                num_partitions=partitions,
                replication_factor=replication_factor,
                topic_configs=topic_config
            )
            self.logger.debug(f"NewTopic object created: {new_topic}")

            print("\n" + "=" * 60)
            print("📝 Creating Kafka Topic")
            print("=" * 60)
            print(f"\nℹ️  Topic Name:         {topic_name}")
            print(f"ℹ️  Partitions:         {partitions}")
            print(f"ℹ️  Replication Factor: {replication_factor}")
            if topic_config:
                print(f"ℹ️  Configuration:      {topic_config}")
            print()

            # Create the topic
            self.logger.info(f"Sending create topic request to Kafka for: {topic_name}")
            result = self.admin_client.create_topics([new_topic], validate_only=False)
            self.logger.debug(f"Create topic result: {result}")

            self.logger.info(f"✅ Topic '{topic_name}' created successfully")
            print(f"✅ Topic '{topic_name}' created successfully!")
            print(f"\n💡 To view topic details, run: python3 create_topic.py --describe {topic_name}")
            print()

            return True

        except TopicAlreadyExistsError as e:
            self.logger.warning(f"Topic '{topic_name}' already exists: {e}")
            print(f"ℹ️  Topic '{topic_name}' already exists")
            print(f"💡 To view topic details, run: python3 create_topic.py --describe {topic_name}")
            return True

        except Exception as e:
            self.logger.error(f"❌ Failed to create topic '{topic_name}': {type(e).__name__}: {e}")
            self.logger.debug(f"Detailed error traceback:", exc_info=True)
            print(f"❌ Failed to create topic: {e}")
            return False

        finally:
            self.logger.debug("Closing admin client connection")
            self.close()

    def list_topics(self):
        """List all Kafka topics"""
        self.logger.info("Listing all Kafka topics")
        if not self.connect():
            self.logger.error("Failed to connect, aborting list topics operation")
            return False

        try:
            print("\n" + "=" * 60)
            print("📋 Existing Kafka Topics")
            print("=" * 60)
            print()

            self.logger.debug("Fetching topic list from Kafka")
            topics = self.admin_client.list_topics()
            self.logger.info(f"Retrieved {len(topics)} topics from Kafka")

            # Filter out internal topics
            user_topics = [t for t in topics if not t.startswith('_')]
            internal_topics = [t for t in topics if t.startswith('_')]
            self.logger.debug(f"User topics: {len(user_topics)}, Internal topics: {len(internal_topics)}")

            if user_topics:
                print("User Topics:")
                for topic in sorted(user_topics):
                    print(f"  • {topic}")
                self.logger.debug(f"User topics: {user_topics}")
            else:
                print("No user topics found")
                self.logger.info("No user topics found in cluster")

            if internal_topics:
                print("\nInternal Topics:")
                for topic in sorted(internal_topics):
                    print(f"  • {topic}")
                self.logger.debug(f"Internal topics: {internal_topics}")

            print(f"\nTotal: {len(topics)} topics ({len(user_topics)} user, {len(internal_topics)} internal)")
            print()

            return True

        except Exception as e:
            self.logger.error(f"❌ Failed to list topics: {type(e).__name__}: {e}")
            self.logger.debug("Error details:", exc_info=True)
            print(f"❌ Failed to list topics: {e}")
            return False

        finally:
            self.close()

    def describe_topic(self, topic_name, reconnect=True):
        """Describe a specific topic"""
        self.logger.info(f"Describing topic: {topic_name}")
        if reconnect and not self.connect():
            self.logger.error("Failed to connect, aborting describe topic operation")
            return False

        try:
            print("\n" + "=" * 60)
            print(f"📊 Topic Details: {topic_name}")
            print("=" * 60)
            print()

            # Check if topic exists using list_topics
            self.logger.debug(f"Fetching metadata for topic: {topic_name}")
            all_topics = self.admin_client.list_topics()

            if topic_name not in all_topics:
                self.logger.warning(f"Topic '{topic_name}' not found in cluster")
                print(f"❌ Topic '{topic_name}' not found")
                return False

            # Use the KafkaConsumer to get topic metadata (more reliable)
            from kafka import KafkaConsumer
            consumer = KafkaConsumer(
                bootstrap_servers=self.bootstrap_servers,
                request_timeout_ms=10000
            )

            partitions = consumer.partitions_for_topic(topic_name)

            if partitions is None:
                self.logger.warning(f"Could not get partitions for topic '{topic_name}'")
                print(f"❌ Could not fetch partition details")
                consumer.close()
                return False

            self.logger.info(f"Topic '{topic_name}' has {len(partitions)} partitions")

            print(f"Topic Name: {topic_name}")
            print(f"Partitions: {len(partitions)}")
            print()
            print("Partition Details:")
            print("-" * 60)

            for partition_id in sorted(partitions):
                print(f"  Partition {partition_id}: Available")

            consumer.close()

            print()

            # Get topic configuration
            try:
                self.logger.debug(f"Fetching configuration for topic: {topic_name}")
                config_resource = ConfigResource(
                    ConfigResourceType.TOPIC,
                    topic_name
                )
                configs = self.admin_client.describe_configs([config_resource])

                if configs:
                    print("Configuration:")
                    print("-" * 60)
                    config_count = 0
                    for config in configs:
                        # config.resources is a list: [error_code, error_message, resource_type, name, configs]
                        if hasattr(config, 'resources') and len(config.resources) > 0:
                            resource = config.resources[0]
                            if len(resource) > 4:
                                config_dict = resource[4]
                                # Handle both dict and list formats
                                if isinstance(config_dict, dict):
                                    for key, value in config_dict.items():
                                        if hasattr(value, 'is_default') and not value.is_default:
                                            print(f"  {key}: {value.value}")
                                            self.logger.debug(f"Config: {key}={value.value}")
                                            config_count += 1
                                elif isinstance(config_dict, list):
                                    for config_entry in config_dict:
                                        if hasattr(config_entry, 'name') and hasattr(config_entry, 'is_default'):
                                            if not config_entry.is_default:
                                                print(f"  {config_entry.name}: {config_entry.value}")
                                                self.logger.debug(f"Config: {config_entry.name}={config_entry.value}")
                                                config_count += 1
                    if config_count == 0:
                        print("  (using default configurations)")
                    print()
            except Exception as config_error:
                self.logger.warning(f"Could not fetch configuration: {config_error}")
                self.logger.debug(f"Configuration error details:", exc_info=True)
                pass  # Configuration might not be available

            return True

        except Exception as e:
            self.logger.error(f"❌ Failed to describe topic '{topic_name}': {type(e).__name__}: {e}")
            self.logger.debug("Error details:", exc_info=True)
            print(f"❌ Failed to describe topic: {e}")
            return False

        finally:
            if reconnect:
                self.close()

    def delete_topic(self, topic_name):
        """Delete a Kafka topic"""
        self.logger.info(f"Deleting topic: {topic_name}")
        if not self.connect():
            self.logger.error("Failed to connect, aborting delete topic operation")
            return False

        try:
            print(f"\nℹ️  Deleting topic: {topic_name}")

            self.logger.debug(f"Sending delete request for topic: {topic_name}")
            result = self.admin_client.delete_topics([topic_name])
            self.logger.debug(f"Delete topic result: {result}")

            self.logger.info(f"✅ Topic '{topic_name}' deleted successfully")
            print(f"✅ Topic '{topic_name}' deleted successfully!")
            print()

            return True

        except UnknownTopicOrPartitionError as e:
            self.logger.warning(f"Topic '{topic_name}' not found: {e}")
            print(f"❌ Topic '{topic_name}' not found")
            return False

        except Exception as e:
            self.logger.error(f"❌ Failed to delete topic '{topic_name}': {type(e).__name__}: {e}")
            self.logger.debug("Error details:", exc_info=True)
            print(f"❌ Failed to delete topic: {e}")
            return False

        finally:
            self.close()


def main():
    """Main CLI function"""
    parser = argparse.ArgumentParser(
        description='Kafka Topic Management Tool',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Create topic with defaults (3 partitions, RF=3)
  %(prog)s my-topic

  # Create topic with 5 partitions and replication factor 2
  %(prog)s my-topic -p 5 -r 2

  # Create topic with custom configuration
  %(prog)s my-topic -p 10 -r 3 --config retention.ms=86400000

  # List all topics
  %(prog)s --list

  # Describe a topic
  %(prog)s --describe my-topic

  # Delete a topic
  %(prog)s --delete my-topic
        """
    )

    parser.add_argument('topic', nargs='?', help='Topic name')
    parser.add_argument('-p', '--partitions', type=int, default=DEFAULT_PARTITIONS,
                       help=f'Number of partitions (default: {DEFAULT_PARTITIONS})')
    parser.add_argument('-r', '--replication-factor', type=int, default=DEFAULT_REPLICATION_FACTOR,
                       help=f'Replication factor (default: {DEFAULT_REPLICATION_FACTOR})')
    parser.add_argument('--config', action='append',
                       help='Topic configuration (format: key=value, can be used multiple times)')
    parser.add_argument('-l', '--list', action='store_true',
                       help='List all topics')
    parser.add_argument('-d', '--describe', metavar='TOPIC',
                       help='Describe a topic')
    parser.add_argument('--delete', metavar='TOPIC',
                       help='Delete a topic')
    parser.add_argument('-b', '--bootstrap-servers',
                       default=','.join(BOOTSTRAP_SERVERS),
                       help=f'Bootstrap servers (default: {",".join(BOOTSTRAP_SERVERS)})')
    parser.add_argument('--log-level', choices=['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL'],
                       default='INFO',
                       help='Set logging level (default: INFO)')
    parser.add_argument('--log-file', metavar='FILE',
                       help='Write logs to file (default: stdout only)')

    args = parser.parse_args()

    # Setup global logging
    global logger
    logger = setup_logging(log_level=args.log_level, log_file=args.log_file)
    logger.info("=== Kafka Topic Management Tool Started ===")
    logger.info(f"Arguments: {vars(args)}")

    # Parse bootstrap servers
    bootstrap_servers = args.bootstrap_servers.split(',')
    logger.info(f"Bootstrap servers: {bootstrap_servers}")
    manager = KafkaTopicManager(bootstrap_servers, log_level=args.log_level)

    # Execute command
    if args.list:
        manager.list_topics()
    elif args.describe:
        manager.describe_topic(args.describe)
    elif args.delete:
        manager.delete_topic(args.delete)
    elif args.topic:
        # Parse config
        config = {}
        if args.config:
            for cfg in args.config:
                if '=' in cfg:
                    key, value = cfg.split('=', 1)
                    config[key] = value

        manager.create_topic(
            args.topic,
            args.partitions,
            args.replication_factor,
            config
        )
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
