#!/usr/bin/env python3
"""
Comprehensive Kafka Testing Script
Tests producer, consumer, and performance
"""

import json
import time
from datetime import datetime
from kafka import KafkaProducer, KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

# Kafka configuration
BOOTSTRAP_SERVERS = ['localhost:9092', 'localhost:9093', 'localhost:9094']
TEST_TOPIC = 'performance-test-topic'

def print_header(title):
    print("\n" + "=" * 60)
    print(f"  {title}")
    print("=" * 60)

def test_admin_connection():
    """Test 1: Admin API Connection"""
    print_header("🔌 Test 1: Admin API Connection")
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            client_id='test-admin'
        )
        print("✅ Successfully connected to Kafka cluster")

        # List topics
        topics = admin.list_topics()
        print(f"✅ Found {len(topics)} topics: {topics}")

        admin.close()
        return True
    except Exception as e:
        print(f"❌ Failed to connect: {e}")
        return False

def test_create_topic():
    """Test 2: Topic Creation"""
    print_header("📝 Test 2: Create Topic")
    try:
        admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)

        topic = NewTopic(
            name=TEST_TOPIC,
            num_partitions=3,
            replication_factor=3
        )

        try:
            admin.create_topics([topic])
            print(f"✅ Created topic: {TEST_TOPIC}")
        except TopicAlreadyExistsError:
            print(f"ℹ️  Topic {TEST_TOPIC} already exists")

        admin.close()
        return True
    except Exception as e:
        print(f"❌ Failed to create topic: {e}")
        return False

def test_producer():
    """Test 3: Producer Performance"""
    print_header("📤 Test 3: Producer Performance")
    try:
        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',  # Wait for all replicas
            compression_type='snappy'
        )

        print(f"Sending 100 messages to {TEST_TOPIC}...")
        start_time = time.time()

        for i in range(100):
            message = {
                'id': i,
                'timestamp': datetime.now().isoformat(),
                'data': f'Test message {i}',
                'value': i * 10
            }
            producer.send(TEST_TOPIC, value=message)

        producer.flush()  # Wait for all messages to be sent
        elapsed = time.time() - start_time

        print(f"✅ Sent 100 messages in {elapsed:.2f} seconds")
        print(f"✅ Throughput: {100/elapsed:.2f} messages/second")

        producer.close()
        return True
    except Exception as e:
        print(f"❌ Producer test failed: {e}")
        return False

def test_consumer():
    """Test 4: Consumer Performance"""
    print_header("📥 Test 4: Consumer Performance")
    try:
        consumer = KafkaConsumer(
            TEST_TOPIC,
            bootstrap_servers=BOOTSTRAP_SERVERS,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='test-consumer-group',
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            consumer_timeout_ms=5000  # Stop after 5 seconds of no messages
        )

        print(f"Consuming messages from {TEST_TOPIC}...")
        start_time = time.time()
        message_count = 0

        for message in consumer:
            message_count += 1
            if message_count <= 5:
                print(f"  Message {message_count}: {message.value}")

        elapsed = time.time() - start_time

        print(f"✅ Consumed {message_count} messages in {elapsed:.2f} seconds")
        if elapsed > 0:
            print(f"✅ Throughput: {message_count/elapsed:.2f} messages/second")

        consumer.close()
        return True
    except Exception as e:
        print(f"❌ Consumer test failed: {e}")
        return False

def test_replication():
    """Test 5: Replication Check"""
    print_header("🔄 Test 5: Replication Status")
    try:
        admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)

        # Get topic metadata
        metadata = admin._client.cluster
        topic_metadata = metadata.topics()

        if TEST_TOPIC in topic_metadata:
            partitions = metadata.partitions_for_topic(TEST_TOPIC)
            print(f"✅ Topic: {TEST_TOPIC}")
            print(f"✅ Partitions: {len(partitions)}")

            for partition in partitions:
                leader = metadata.leader_for_partition(TEST_TOPIC, partition)
                replicas = metadata.replicas_for_partition(TEST_TOPIC, partition)
                print(f"  Partition {partition}: Leader={leader}, Replicas={len(replicas)}")

        admin.close()
        return True
    except Exception as e:
        print(f"❌ Replication check failed: {e}")
        return False

def main():
    """Run all tests"""
    print_header("🚀 Kafka Cluster Testing Suite")
    print(f"Bootstrap Servers: {BOOTSTRAP_SERVERS}")
    print(f"Test Topic: {TEST_TOPIC}")

    tests = [
        ("Admin Connection", test_admin_connection),
        ("Topic Creation", test_create_topic),
        ("Producer", test_producer),
        ("Consumer", test_consumer),
        ("Replication", test_replication),
    ]

    results = []
    for name, test_func in tests:
        try:
            result = test_func()
            results.append((name, result))
            time.sleep(1)  # Brief pause between tests
        except KeyboardInterrupt:
            print("\n⚠️  Tests interrupted by user")
            break
        except Exception as e:
            print(f"❌ Unexpected error in {name}: {e}")
            results.append((name, False))

    # Summary
    print_header("📊 Test Summary")
    passed = sum(1 for _, result in results if result)
    total = len(results)

    for name, result in results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"  {status}  {name}")

    print(f"\n🎯 Results: {passed}/{total} tests passed")

    if passed == total:
        print("🎉 All tests PASSED! Kafka cluster is healthy!")
    else:
        print("⚠️  Some tests failed. Check the output above.")

    print("=" * 60)

if __name__ == "__main__":
    main()
