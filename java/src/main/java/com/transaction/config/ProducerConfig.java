package com.transaction.config;

import java.util.Properties;

/**
 * Kafka Producer Configuration
 * Optimized for high-throughput (333k+ msg/sec)
 */
public class ProducerConfig {

    public static Properties createConfig(String bootstrapServers,
                                         int batchSize,
                                         int lingerMs,
                                         String compressionType) {
        Properties props = new Properties();

        // Connection settings
        props.put("bootstrap.servers", bootstrapServers);
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        // Performance optimizations for 200k+ TPS
        props.put("batch.size", batchSize);              // Large batches for throughput
        props.put("linger.ms", lingerMs);                // Wait time for batching
        props.put("compression.type", compressionType);  // LZ4 (fastest)
        props.put("acks", "0");                          // Fire-and-forget for max speed
        props.put("buffer.memory", 134217728);           // 128MB buffer (doubled)
        props.put("max.in.flight.requests.per.connection", 10);  // More concurrent requests

        // Additional tuning for extreme throughput
        props.put("send.buffer.bytes", 1048576);         // 1MB send buffer
        props.put("receive.buffer.bytes", 1048576);      // 1MB receive buffer
        props.put("retries", 0);                         // No retries for max speed
        props.put("max.block.ms", 60000);                // 60 seconds
        props.put("request.timeout.ms", 30000);          // 30 seconds
        props.put("metadata.max.age.ms", 300000);        // 5 minutes

        return props;
    }

    /**
     * Create default high-performance configuration
     */
    public static Properties createDefaultConfig(String bootstrapServers) {
        return createConfig(
            bootstrapServers,
            1048576,  // 1MB batch size
            10,       // 10ms linger
            "lz4"     // LZ4 compression
        );
    }
}
