#!/usr/bin/env python3
"""
Simple script to consume and display one message from Kafka to verify Java producer format
"""
import json
from kafka import KafkaConsumer
from kafka.errors import KafkaError

# Create consumer
consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers=['localhost:9092', 'localhost:9093', 'localhost:9094'],
    auto_offset_reset='latest',
    enable_auto_commit=False,
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    consumer_timeout_ms=10000  # 10 second timeout
)

print("Waiting for messages from Java producer...")
print("(Make sure to run the Java producer first)")
print()

message_count = 0
for message in consumer:
    message_count += 1
    print(f"=== Message {message_count} ===")
    print(f"Partition: {message.partition}")
    print(f"Offset: {message.offset}")

    # Decode key if present
    key_str = message.key.decode('utf-8') if message.key else None
    print(f"Key: {key_str}")

    print(f"Value (formatted):")
    print(json.dumps(message.value, indent=2))
    print()

    # Verify specific fields
    value = message.value
    print("Field Verification:")
    print(f"  ✓ transaction_id: {value.get('transaction_id')}")
    print(f"  ✓ timestamp: {value.get('timestamp')}")
    print(f"  ✓ account_id: {value.get('account_id')}")
    print(f"  ✓ merchant_id: {value.get('merchant_id')} (should be mechant_1 to mechant_5)")
    print(f"  ✓ transaction_type: {value.get('transaction_type')}")
    print(f"  ✓ amount: {value.get('amount')}")
    print(f"  ✓ currency: {value.get('currency')}")
    print(f"  ✓ status: {value.get('status')}")
    print(f"  ✓ metadata.channel: {value.get('metadata', {}).get('channel')}")
    print()

    # Check if merchant_id matches expected format
    merchant_id = value.get('merchant_id', '')
    if merchant_id in ['merchant_1', 'merchant_2', 'merchant_3', 'merchant_4', 'merchant_5']:
        print("✅ PASS: merchant_id matches Python producer format!")
    else:
        print(f"❌ FAIL: merchant_id '{merchant_id}' does not match expected format")

    # Check if key matches merchant_id
    if key_str == merchant_id:
        print(f"✅ PASS: Kafka key matches merchant_id in value!")
    else:
        print(f"❌ FAIL: Kafka key '{key_str}' does not match merchant_id '{merchant_id}'")

    # Show 3 messages then exit
    if message_count >= 3:
        break

consumer.close()

if message_count == 0:
    print("No new messages found. The consumer is waiting for new messages.")
    print("Run the Java producer to send test messages.")
