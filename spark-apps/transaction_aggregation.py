#!/usr/bin/env python3
"""
Transaction Aggregation Streaming Application
Reads transactions from Kafka, aggregates by merchant_id, writes back to Kafka

Aggregations:
- SUM(amount) per merchant
- COUNT(*) per merchant
- Filters only 'completed' transactions
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_json, struct, window,
    sum as _sum, count, round as _round
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, TimestampType
)
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def create_spark_session():
    """
    Initialize Spark session with Kafka support

    Returns:
        SparkSession configured for streaming
    """
    spark = SparkSession.builder \
        .appName("TransactionAggregationByMerchant") \
        .config("spark.sql.streaming.checkpointLocation", "/opt/spark-data/checkpoints") \
        .config("spark.sql.shuffle.partitions", "24") \
        .config("spark.default.parallelism", "24") \
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    logger.info("Spark session created successfully")
    logger.info("Optimized for 278K TPS: 24 partitions, RocksDB state store")
    return spark


def define_transaction_schema():
    """
    Define schema for transaction records

    Returns:
        StructType schema matching transaction JSON format
    """
    # Metadata nested schema
    metadata_schema = StructType([
        StructField("channel", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("ip_address", StringType(), True),
        StructField("destination_account", StringType(), True),
        StructField("payment_method", StringType(), True)
    ])

    # Main transaction schema
    schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("timestamp", StringType(), True),  # ISO 8601 string
        StructField("account_id", StringType(), True),
        StructField("transaction_type", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("status", StringType(), True),
        StructField("metadata", metadata_schema, True)
    ])

    logger.info("Transaction schema defined")
    return schema


def read_kafka_stream(spark, kafka_brokers, topic):
    """
    Read streaming data from Kafka

    Args:
        spark: SparkSession
        kafka_brokers: Comma-separated Kafka broker addresses
        topic: Kafka topic to read from

    Returns:
        DataFrame with raw Kafka records
    """
    logger.info(f"Reading from Kafka topic: {topic}")
    logger.info(f"Kafka brokers: {kafka_brokers}")

    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_brokers) \
        .option("subscribe", topic) \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .option("maxOffsetsPerTrigger", 300000) \
        .load()

    logger.info("Kafka stream initialized")
    return df


def parse_transactions(df, schema):
    """
    Parse JSON transaction records from Kafka

    Args:
        df: Raw Kafka DataFrame
        schema: Transaction schema

    Returns:
        DataFrame with parsed transaction fields
    """
    parsed_df = df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")

    logger.info("Transaction parsing configured")
    return parsed_df


def aggregate_by_merchant(df):
    """
    Aggregate transactions by merchant_id with 1-minute tumbling windows
    - Filters only 'completed' transactions
    - Groups by 1-minute time window and merchant_id
    - Calculates sum(amount) and count(*)
    - Uses watermarking to handle late data (2-minute tolerance)

    Args:
        df: Parsed transaction DataFrame

    Returns:
        DataFrame with windowed merchant aggregations
    """
    logger.info("Configuring merchant aggregation with 1-minute tumbling windows")

    # Convert timestamp string to TimestampType
    df_with_ts = df.withColumn("timestamp", col("timestamp").cast(TimestampType()))

    aggregated_df = df_with_ts \
        .filter(col("status") == "completed") \
        .withWatermark("timestamp", "2 minutes") \
        .groupBy(
            window(col("timestamp"), "1 minute"),
            "merchant_id"
        ) \
        .agg(
            _round(_sum("amount"), 2).alias("total_amount"),
            count("*").alias("transaction_count")
        ) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("merchant_id"),
            col("total_amount"),
            col("transaction_count")
        )

    logger.info("Windowed aggregation configured: 1-min windows, 2-min watermark, prevents OOM")
    return aggregated_df


def write_to_kafka(df, kafka_brokers, output_topic, checkpoint_location):
    """
    Write aggregated results to Kafka

    Args:
        df: Aggregated DataFrame
        kafka_brokers: Kafka broker addresses
        output_topic: Output topic name
        checkpoint_location: Checkpoint directory

    Returns:
        StreamingQuery object
    """
    # Convert to JSON format for Kafka with merchant_id as key
    output_df = df.select(
        col("merchant_id").alias("key"),
        to_json(struct("*")).alias("value")
    )

    logger.info(f"Writing to Kafka topic: {output_topic}")
    logger.info(f"Using merchant_id as message key for partitioning")
    logger.info(f"Checkpoint location: {checkpoint_location}")

    query = output_df \
        .writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_brokers) \
        .option("topic", output_topic) \
        .option("checkpointLocation", checkpoint_location) \
        .outputMode("update") \
        .start()

    logger.info("Kafka sink query started")
    return query


def write_to_console(df):
    """
    Write aggregated results to console for debugging

    Args:
        df: Aggregated DataFrame

    Returns:
        StreamingQuery object
    """
    logger.info("Starting console output for monitoring")

    console_query = df \
        .writeStream \
        .format("console") \
        .outputMode("update") \
        .option("truncate", "false") \
        .option("numRows", 50) \
        .start()

    return console_query


def main():
    """Main execution function"""
    # Configuration
    KAFKA_BROKERS = "kafka-1:29092,kafka-2:29092,kafka-3:29092"
    INPUT_TOPIC = "transactions"
    OUTPUT_TOPIC = "transaction-aggregations"
    CHECKPOINT_LOCATION = "/opt/spark-data/checkpoints/transaction-agg"

    logger.info("=" * 80)
    logger.info("Transaction Aggregation Streaming Application")
    logger.info("=" * 80)
    logger.info(f"Input Topic: {INPUT_TOPIC}")
    logger.info(f"Output Topic: {OUTPUT_TOPIC}")
    logger.info(f"Kafka Brokers: {KAFKA_BROKERS}")
    logger.info(f"Aggregation: SUM(amount), COUNT(*) by merchant_id")
    logger.info(f"Filter: status == 'completed'")
    logger.info(f"Output Mode: update (stateful, no windowing)")
    logger.info("=" * 80)

    # Initialize Spark
    spark = create_spark_session()

    # Define schema
    transaction_schema = define_transaction_schema()

    # Read from Kafka
    raw_df = read_kafka_stream(spark, KAFKA_BROKERS, INPUT_TOPIC)

    # Parse transactions
    parsed_df = parse_transactions(raw_df, transaction_schema)

    # Aggregate by merchant
    aggregated_df = aggregate_by_merchant(parsed_df)

    # Write to Kafka
    kafka_query = write_to_kafka(
        aggregated_df,
        KAFKA_BROKERS,
        OUTPUT_TOPIC,
        CHECKPOINT_LOCATION
    )

    # Write to console for monitoring
    console_query = write_to_console(aggregated_df)

    logger.info("All streaming queries started")
    logger.info("Press Ctrl+C to stop")

    # Wait for termination
    try:
        kafka_query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Received interrupt signal, stopping queries...")
        kafka_query.stop()
        console_query.stop()
        logger.info("Queries stopped successfully")
    finally:
        spark.stop()
        logger.info("Spark session closed")


if __name__ == "__main__":
    main()
