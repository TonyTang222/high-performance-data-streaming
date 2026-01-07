package com.transaction;

import com.transaction.config.ProducerConfig;
import com.transaction.generator.TransactionGenerator;
import com.transaction.producer.HighPerformanceProducer;
import org.apache.commons.cli.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

/**
 * Command-line interface for the High-Performance Transaction Producer
 *
 * Usage:
 *   java -jar transaction-producer.jar \
 *     --bootstrap-servers localhost:9092,localhost:9093,localhost:9094 \
 *     --topic transactions \
 *     --threads 8 \
 *     --records 1000000 \
 *     --target-rate 333333 \
 *     --duration 60
 */
public class TransactionProducerCLI {
    private static final Logger logger = LoggerFactory.getLogger(TransactionProducerCLI.class);

    public static void main(String[] args) {
        Options options = createOptions();
        CommandLineParser parser = new DefaultParser();
        HelpFormatter formatter = new HelpFormatter();

        try {
            CommandLine cmd = parser.parse(options, args);

            // Parse arguments
            String bootstrapServers = cmd.getOptionValue("bootstrap-servers", "localhost:9092,localhost:9093,localhost:9094");
            String topic = cmd.getOptionValue("topic", "transactions");
            int threads = Integer.parseInt(cmd.getOptionValue("threads", "8"));
            long records = Long.parseLong(cmd.getOptionValue("records", "0"));
            int targetRate = Integer.parseInt(cmd.getOptionValue("target-rate", "0"));
            int duration = Integer.parseInt(cmd.getOptionValue("duration", "0"));
            int batchSize = Integer.parseInt(cmd.getOptionValue("batch-size", "1048576"));
            int lingerMs = Integer.parseInt(cmd.getOptionValue("linger-ms", "10"));
            String compression = cmd.getOptionValue("compression", "lz4");
            int numAccounts = Integer.parseInt(cmd.getOptionValue("num-accounts", "100000"));
            int numMerchants = Integer.parseInt(cmd.getOptionValue("num-merchants", "10000"));

            // Print configuration
            logger.info("=== High-Performance Transaction Producer ===");
            logger.info("Bootstrap Servers: {}", bootstrapServers);
            logger.info("Topic: {}", topic);
            logger.info("Threads: {}", threads);
            logger.info("Target Records: {}", records > 0 ? records : "unlimited");
            logger.info("Target Rate: {}", targetRate > 0 ? targetRate + " msg/sec" : "unlimited");
            logger.info("Duration: {}", duration > 0 ? duration + " seconds" : "unlimited");
            logger.info("Batch Size: {} bytes", batchSize);
            logger.info("Linger: {} ms", lingerMs);
            logger.info("Compression: {}", compression);
            logger.info("Accounts: {}, Merchants: {}", numAccounts, numMerchants);
            logger.info("===========================================");

            // Validate configuration
            if (records == 0 && targetRate == 0 && duration == 0) {
                logger.warn("No limits specified - producer will run indefinitely until Ctrl+C");
            }

            // Create Kafka configuration
            Properties kafkaConfig = ProducerConfig.createConfig(
                bootstrapServers,
                batchSize,
                lingerMs,
                compression
            );

            // Create transaction generator
            String[] currencies = {"USD", "EUR", "GBP", "JPY", "AUD"};
            TransactionGenerator generator = new TransactionGenerator(
                numAccounts,
                numMerchants,
                currencies
            );

            // Create high-performance producer
            HighPerformanceProducer producer = new HighPerformanceProducer(
                topic,
                threads,
                generator,
                kafkaConfig
            );

            // Setup shutdown hook for graceful termination
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                logger.info("\nShutdown signal received...");
                producer.stop();
                logger.info("Producer shutdown complete.");
                logger.info("Final Statistics:");
                logger.info("  Messages Sent: {}", producer.getMessagesSent());
                logger.info("  Messages Failed: {}", producer.getMessagesFailed());
            }));

            // Start producer
            logger.info("Starting producer... (Press Ctrl+C to stop)");
            long startTime = System.currentTimeMillis();
            producer.start(records, targetRate, duration);

            // Wait for completion or Ctrl+C
            if (duration > 0) {
                Thread.sleep(duration * 1000L + 5000);  // Add 5 seconds buffer
                producer.stop();
                long elapsed = (System.currentTimeMillis() - startTime) / 1000;
                logger.info("Producer completed in {} seconds", elapsed);
                logger.info("Final Statistics:");
                logger.info("  Messages Sent: {}", producer.getMessagesSent());
                logger.info("  Messages Failed: {}", producer.getMessagesFailed());
                logger.info("  Average Throughput: {} msg/sec",
                    producer.getMessagesSent() / Math.max(1, elapsed));
            } else {
                // Run indefinitely until Ctrl+C
                while (true) {
                    Thread.sleep(10000);
                }
            }

        } catch (ParseException e) {
            logger.error("Failed to parse command line arguments: {}", e.getMessage());
            formatter.printHelp("transaction-producer", options);
            System.exit(1);
        } catch (Exception e) {
            logger.error("Producer error: {}", e.getMessage(), e);
            System.exit(1);
        }
    }

    /**
     * Create CLI options
     */
    private static Options createOptions() {
        Options options = new Options();

        options.addOption(Option.builder("b")
            .longOpt("bootstrap-servers")
            .hasArg()
            .desc("Kafka bootstrap servers (default: localhost:9092,localhost:9093,localhost:9094)")
            .build());

        options.addOption(Option.builder("t")
            .longOpt("topic")
            .hasArg()
            .desc("Kafka topic name (default: transactions)")
            .build());

        options.addOption(Option.builder("n")
            .longOpt("threads")
            .hasArg()
            .desc("Number of producer threads (default: 8)")
            .build());

        options.addOption(Option.builder("r")
            .longOpt("records")
            .hasArg()
            .desc("Total records to produce, 0=unlimited (default: 0)")
            .build());

        options.addOption(Option.builder("R")
            .longOpt("target-rate")
            .hasArg()
            .desc("Target messages/sec, 0=unlimited (default: 0)")
            .build());

        options.addOption(Option.builder("d")
            .longOpt("duration")
            .hasArg()
            .desc("Duration in seconds, 0=unlimited (default: 0)")
            .build());

        options.addOption(Option.builder()
            .longOpt("batch-size")
            .hasArg()
            .desc("Kafka batch size in bytes (default: 1048576)")
            .build());

        options.addOption(Option.builder()
            .longOpt("linger-ms")
            .hasArg()
            .desc("Kafka linger time in ms (default: 10)")
            .build());

        options.addOption(Option.builder("c")
            .longOpt("compression")
            .hasArg()
            .desc("Compression type: lz4, snappy, gzip, zstd (default: lz4)")
            .build());

        options.addOption(Option.builder()
            .longOpt("num-accounts")
            .hasArg()
            .desc("Number of unique account IDs (default: 100000)")
            .build());

        options.addOption(Option.builder()
            .longOpt("num-merchants")
            .hasArg()
            .desc("Number of unique merchant IDs (default: 10000)")
            .build());

        options.addOption(Option.builder("h")
            .longOpt("help")
            .desc("Print this help message")
            .build());

        return options;
    }
}
