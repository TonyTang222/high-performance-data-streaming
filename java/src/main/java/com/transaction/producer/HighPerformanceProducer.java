package com.transaction.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.transaction.generator.TransactionGenerator;
import com.transaction.model.Transaction;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * High-performance multi-threaded Kafka producer
 * Optimized for 333k+ messages/second throughput
 */
public class HighPerformanceProducer {
    private static final Logger logger = LoggerFactory.getLogger(HighPerformanceProducer.class);

    private final String topic;
    private final int numThreads;
    private final TransactionGenerator generator;
    private final ObjectMapper objectMapper;
    private final ExecutorService executorService;
    private final AtomicBoolean running;
    private final AtomicLong messagesSent;
    private final AtomicLong messagesFailed;
    private final Properties kafkaConfig;

    public HighPerformanceProducer(String topic, int numThreads,
                                  TransactionGenerator generator,
                                  Properties kafkaConfig) {
        this.topic = topic;
        this.numThreads = numThreads;
        this.generator = generator;
        this.kafkaConfig = kafkaConfig;
        this.objectMapper = new ObjectMapper();
        this.executorService = Executors.newFixedThreadPool(numThreads);
        this.running = new AtomicBoolean(false);
        this.messagesSent = new AtomicLong(0);
        this.messagesFailed = new AtomicLong(0);
    }

    /**
     * Start producing messages
     * @param targetRecords Total records to produce (0 = unlimited)
     * @param targetRate Target messages per second (0 = unlimited)
     * @param durationSeconds Duration in seconds (0 = unlimited)
     */
    public void start(long targetRecords, int targetRate, int durationSeconds) {
        running.set(true);
        logger.info("Starting {} producer threads for topic: {}", numThreads, topic);

        long startTime = System.currentTimeMillis();
        long recordsPerThread = targetRecords > 0 ? targetRecords / numThreads : 0;
        int ratePerThread = targetRate > 0 ? targetRate / numThreads : 0;

        // Start producer threads
        for (int i = 0; i < numThreads; i++) {
            final int threadId = i;
            executorService.submit(() -> producerThread(
                threadId,
                recordsPerThread,
                ratePerThread,
                durationSeconds,
                startTime
            ));
        }

        // Start metrics reporting thread
        startMetricsReporter(startTime);
    }

    /**
     * Producer thread - sends messages asynchronously
     */
    private void producerThread(int threadId, long targetRecords, int targetRate,
                                int durationSeconds, long startTime) {
        KafkaProducer<String, String> producer = new KafkaProducer<>(kafkaConfig);
        logger.info("Producer thread {} started", threadId);

        long recordsSent = 0;
        long lastReportTime = System.currentTimeMillis();

        try {
            while (running.get()) {
                // Check termination conditions
                if (targetRecords > 0 && recordsSent >= targetRecords) {
                    break;
                }
                if (durationSeconds > 0 &&
                    (System.currentTimeMillis() - startTime) > durationSeconds * 1000L) {
                    break;
                }

                // Generate and send transaction
                Transaction transaction = generator.generateTransaction();
                String json = objectMapper.writeValueAsString(transaction);

                ProducerRecord<String, String> record = new ProducerRecord<>(
                    topic,
                    transaction.getMerchantId(),  // Use merchant_id as key for partitioning
                    json
                );

                // Send asynchronously with callback
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        messagesFailed.incrementAndGet();
                        logger.error("Failed to send message: {}", exception.getMessage());
                    } else {
                        messagesSent.incrementAndGet();
                    }
                });

                recordsSent++;

                // Rate limiting (if specified)
                if (targetRate > 0) {
                    long elapsedMs = System.currentTimeMillis() - lastReportTime;
                    if (elapsedMs < 1000) {
                        long expectedRecords = (targetRate * elapsedMs) / 1000;
                        if (recordsSent > expectedRecords) {
                            Thread.sleep(1);  // Small delay for rate limiting
                        }
                    } else {
                        lastReportTime = System.currentTimeMillis();
                    }
                }
            }
        } catch (Exception e) {
            logger.error("Producer thread {} error: {}", threadId, e.getMessage(), e);
        } finally {
            producer.flush();
            producer.close();
            logger.info("Producer thread {} stopped. Sent {} messages", threadId, recordsSent);
        }
    }

    /**
     * Metrics reporting thread - reports progress every 10 seconds
     */
    private void startMetricsReporter(long startTime) {
        Thread reporter = new Thread(() -> {
            long lastMessages = 0;
            long lastTime = System.currentTimeMillis();

            while (running.get()) {
                try {
                    Thread.sleep(10000);  // Report every 10 seconds

                    long currentMessages = messagesSent.get();
                    long currentTime = System.currentTimeMillis();
                    long elapsedSeconds = (currentTime - lastTime) / 1000;

                    if (elapsedSeconds > 0) {
                        long messagesInPeriod = currentMessages - lastMessages;
                        long throughput = messagesInPeriod / elapsedSeconds;
                        long totalElapsed = (currentTime - startTime) / 1000;

                        logger.info("Progress: {} messages sent, {} failed | " +
                                   "Throughput: {} msg/sec | Elapsed: {} sec",
                            currentMessages, messagesFailed.get(), throughput, totalElapsed);

                        lastMessages = currentMessages;
                        lastTime = currentTime;
                    }
                } catch (InterruptedException e) {
                    break;
                }
            }
        });
        reporter.setDaemon(true);
        reporter.start();
    }

    /**
     * Stop the producer gracefully
     */
    public void stop() {
        logger.info("Stopping producer...");
        running.set(false);
        executorService.shutdown();

        try {
            if (!executorService.awaitTermination(30, TimeUnit.SECONDS)) {
                executorService.shutdownNow();
            }
        } catch (InterruptedException e) {
            executorService.shutdownNow();
        }

        logger.info("Producer stopped. Total sent: {}, Failed: {}",
            messagesSent.get(), messagesFailed.get());
    }

    /**
     * Get total messages sent
     */
    public long getMessagesSent() {
        return messagesSent.get();
    }

    /**
     * Get total messages failed
     */
    public long getMessagesFailed() {
        return messagesFailed.get();
    }
}
