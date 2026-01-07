# Transaction Records Schema

## Overview

This document defines the schema for financial transaction records produced to Kafka by the high-performance transaction producer.

---

## Transaction Record Structure

```json
{
    "transaction_id": "550e8400-e29b-41d4-a716-446655440000",
    "timestamp": "2025-11-25T10:30:45.123456",
    "account_id": "acc_00012345",
    "transaction_type": "debit",
    "amount": 125.50,
    "currency": "USD",
    "merchant_id": "merch_001234",
    "status": "completed",
    "metadata": {
        "channel": "mobile",
        "device_id": "device_54321",
        "ip_address": "192.168.1.100"
    }
}
```

---

## Field Definitions

### transaction_id
- **Type**: String (UUID v4)
- **Required**: Yes
- **Description**: Unique identifier for the transaction
- **Format**: UUID (e.g., `550e8400-e29b-41d4-a716-446655440000`)
- **Generated**: Automatically using `uuid.uuid4()`

### timestamp
- **Type**: String (ISO 8601)
- **Required**: Yes
- **Description**: Timestamp when the transaction was created
- **Format**: ISO 8601 with microseconds (e.g., `2025-11-25T10:30:45.123456`)
- **Generated**: Automatically using `datetime.now().isoformat()`

### account_id
- **Type**: String
- **Required**: Yes
- **Description**: Identifier for the account initiating the transaction
- **Format**: `acc_XXXXXXXX` where X is a zero-padded 8-digit number
- **Range**: `acc_00000001` to `acc_00100000` (configurable, default 100,000 accounts)
- **Example**: `acc_00012345`

### transaction_type
- **Type**: String (Enum)
- **Required**: Yes
- **Description**: Type of financial transaction
- **Allowed Values**:
  - `debit` - Money withdrawn from account (40% frequency)
  - `credit` - Money deposited to account (30% frequency)
  - `transfer` - Money transferred between accounts (20% frequency)
  - `payment` - Payment to merchant (10% frequency)

### amount
- **Type**: Float (2 decimal places)
- **Required**: Yes
- **Description**: Transaction amount in the specified currency
- **Range**: Varies by transaction type:
  - **debit**: $1.00 - $500.00
  - **credit**: $10.00 - $10,000.00
  - **transfer**: $50.00 - $5,000.00
  - **payment**: $5.00 - $1,000.00
- **Format**: Decimal with 2 decimal places
- **Example**: `125.50`

### currency
- **Type**: String (ISO 4217)
- **Required**: Yes
- **Description**: Currency code for the transaction amount
- **Format**: 3-letter ISO 4217 currency code
- **Default Values**: `USD`, `EUR`, `GBP`, `JPY`, `AUD`
- **Configurable**: Can be customized via `TransactionConfig`
- **Example**: `USD`

### merchant_id
- **Type**: String
- **Required**: Yes
- **Description**: Identifier for the merchant or counterparty
- **Format**: `merch_XXXXXX` where X is a zero-padded 6-digit number
- **Range**: `merch_000001` to `merch_010000` (configurable, default 10,000 merchants)
- **Example**: `merch_001234`

### status
- **Type**: String (Enum)
- **Required**: Yes
- **Description**: Current status of the transaction
- **Allowed Values**:
  - `completed` - Transaction successfully processed (90% probability)
  - `pending` - Transaction awaiting processing (8% probability)
  - `failed` - Transaction failed (2% probability)

### metadata
- **Type**: Object (Dictionary)
- **Required**: Yes
- **Description**: Additional transaction details and context
- **Fields**:
  - `channel` (String): Transaction channel - `mobile`, `web`, `atm`, or `pos`
  - `device_id` (String): Device identifier (format: `device_XXXXX`)
  - `ip_address` (String): IP address of the transaction source (format: IPv4)
  - `destination_account` (String): For `transfer` type only, destination account ID
  - `payment_method` (String): For `payment` type only - `card`, `bank_transfer`, or `digital_wallet`

---

## Transaction Type Details

### Debit Transaction
```json
{
    "transaction_id": "a1b2c3d4-e5f6-4a5b-8c9d-0e1f2a3b4c5d",
    "timestamp": "2025-11-25T10:30:45.123456",
    "account_id": "acc_00012345",
    "transaction_type": "debit",
    "amount": 250.00,
    "currency": "USD",
    "merchant_id": "merch_001234",
    "status": "completed",
    "metadata": {
        "channel": "atm",
        "device_id": "device_12345",
        "ip_address": "192.168.1.100"
    }
}
```

**Characteristics:**
- Withdraws money from account
- Amount range: $1 - $500
- Most common transaction type (40%)
- Often used for ATM withdrawals

---

### Credit Transaction
```json
{
    "transaction_id": "b2c3d4e5-f6a7-4b5c-9d0e-1f2a3b4c5d6e",
    "timestamp": "2025-11-25T11:15:30.654321",
    "account_id": "acc_00067890",
    "transaction_type": "credit",
    "amount": 5000.00,
    "currency": "EUR",
    "merchant_id": "merch_005678",
    "status": "completed",
    "metadata": {
        "channel": "web",
        "device_id": "device_67890",
        "ip_address": "10.0.0.50"
    }
}
```

**Characteristics:**
- Deposits money to account
- Amount range: $10 - $10,000
- Second most common (30%)
- Often used for salary deposits, refunds

---

### Transfer Transaction
```json
{
    "transaction_id": "c3d4e5f6-a7b8-4c5d-0e1f-2a3b4c5d6e7f",
    "timestamp": "2025-11-25T12:45:15.987654",
    "account_id": "acc_00098765",
    "transaction_type": "transfer",
    "amount": 1500.00,
    "currency": "GBP",
    "merchant_id": "merch_009876",
    "status": "pending",
    "metadata": {
        "channel": "mobile",
        "device_id": "device_98765",
        "ip_address": "172.16.0.25",
        "destination_account": "acc_00054321"
    }
}
```

**Characteristics:**
- Transfers money between accounts
- Amount range: $50 - $5,000
- Includes destination account in metadata
- 20% of transactions
- Used for P2P transfers, bill payments

---

### Payment Transaction
```json
{
    "transaction_id": "d4e5f6a7-b8c9-4d5e-1f2a-3b4c5d6e7f8a",
    "timestamp": "2025-11-25T14:20:00.111222",
    "account_id": "acc_00011111",
    "transaction_type": "payment",
    "amount": 450.75,
    "currency": "USD",
    "merchant_id": "merch_002222",
    "status": "completed",
    "metadata": {
        "channel": "pos",
        "device_id": "device_11111",
        "ip_address": "192.168.50.100",
        "payment_method": "card"
    }
}
```

**Characteristics:**
- Payment to merchant
- Amount range: $5 - $1,000
- Includes payment method in metadata
- Least common (10%)
- Used for retail purchases, online shopping

---

## Data Distribution

### Transaction Type Distribution
| Type | Probability | Amount Range | Use Cases |
|------|------------|--------------|-----------|
| debit | 40% | $1 - $500 | ATM withdrawals, debit card purchases |
| credit | 30% | $10 - $10,000 | Deposits, salary, refunds |
| transfer | 20% | $50 - $5,000 | P2P transfers, bill payments |
| payment | 10% | $5 - $1,000 | Merchant payments, shopping |

### Status Distribution
| Status | Probability | Description |
|--------|------------|-------------|
| completed | 90% | Successfully processed |
| pending | 8% | Awaiting processing |
| failed | 2% | Processing failed |

### Channel Distribution
| Channel | Description |
|---------|-------------|
| mobile | Mobile app transactions |
| web | Web browser transactions |
| atm | ATM transactions |
| pos | Point of sale (in-store) |

---

## Kafka Topic Configuration

### Recommended Topic Settings

```bash
# Create topic for high-throughput transactions
/opt/anaconda3/bin/python3 scripts/create_topic.py transactions -p 12 -r 3 \
  --config retention.ms=604800000 \
  --config compression.type=snappy
```

**Configuration:**
- **Topic Name**: `transactions`
- **Partitions**: 12 (for parallel processing)
- **Replication Factor**: 3 (high availability)
- **Retention**: 7 days (604,800,000 ms)
- **Compression**: snappy (fast with good ratio)

### Partitioning Strategy

Transactions are partitioned by `account_id` to ensure:
- All transactions for the same account go to the same partition
- Ordering is maintained per account
- Downstream consumers can process account transactions sequentially

```python
# Account ID is used as partition key
key = transaction['account_id'].encode('utf-8')
```

---

## Serialization Formats

### msgpack (Recommended)

**Advantages:**
- 10-20% faster than JSON
- Smaller message size
- Binary format

**Usage:**
```python
producer = TransactionProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    topic='transactions',
    use_msgpack=True
)
```

### JSON

**Advantages:**
- Human-readable
- Easier debugging
- Wide tool support

**Usage:**
```python
producer = TransactionProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    topic='transactions',
    use_msgpack=False
)
```

---

## Usage Examples

### Python Consumer

```python
from kafka import KafkaConsumer
import msgpack

# Create consumer
consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers=['localhost:9092'],
    value_deserializer=lambda m: msgpack.unpackb(m, raw=False),
    auto_offset_reset='earliest'
)

# Process transactions
for message in consumer:
    transaction = message.value
    print(f"Transaction {transaction['transaction_id']}")
    print(f"  Type: {transaction['transaction_type']}")
    print(f"  Amount: {transaction['amount']} {transaction['currency']}")
    print(f"  Status: {transaction['status']}")
```

### Spark Structured Streaming

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("TransactionProcessor").getOrCreate()

# Read from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "transactions") \
    .load()

# Parse transaction data
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("account_id", StringType()),
    StructField("transaction_type", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("merchant_id", StringType()),
    StructField("status", StringType())
])

transactions = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")
```

---

## Validation Rules

### Required Field Validation
- All fields must be present
- No null values allowed
- Empty strings not permitted for string fields

### Format Validation
- `transaction_id`: Must be valid UUID v4
- `timestamp`: Must be valid ISO 8601 format
- `account_id`: Must match pattern `acc_\d{8}`
- `merchant_id`: Must match pattern `merch_\d{6}`
- `currency`: Must be valid ISO 4217 code
- `amount`: Must be positive, 2 decimal places
- `transaction_type`: Must be one of allowed values
- `status`: Must be one of allowed values

### Business Rule Validation
- Amount must be within range for transaction type
- Metadata must include required fields for transaction type
- Transfer transactions must include `destination_account`
- Payment transactions must include `payment_method`

---

## Performance Metrics

### Target Throughput
- **200,000 msg/sec sustained** (720M records/hour)
- **~42 MB/s** (with msgpack compression)
- **Sub-second processing latency**

### Message Size
- **Average**: ~250-300 bytes (msgpack)
- **Average**: ~350-400 bytes (JSON)

---

## See Also

- [transaction_producer.py](../transaction_producer.py) - Transaction generator and producer implementation
- [README.md](../README.md#performance-tuning) - Producer configuration and tuning guide
- [README.md](../README.md) - Main documentation
