package com.transaction.model;

/**
 * Transaction status enum
 * Distribution: completed (90%), pending (8%), failed (2%)
 */
public enum TransactionStatus {
    COMPLETED("completed", 0.90),  // 90% - Successfully processed
    PENDING("pending", 0.08),      // 8% - Awaiting processing
    FAILED("failed", 0.02);        // 2% - Processing failed

    private final String value;
    private final double probability;

    TransactionStatus(String value, double probability) {
        this.value = value;
        this.probability = probability;
    }

    public String getValue() {
        return value;
    }

    public double getProbability() {
        return probability;
    }
}
