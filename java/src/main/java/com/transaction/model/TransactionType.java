package com.transaction.model;

/**
 * Transaction type enum
 * Distribution: debit (40%), credit (30%), transfer (20%), payment (10%)
 */
public enum TransactionType {
    DEBIT("debit", 0.40),       // 40% - ATM withdrawals, debit purchases ($1-$500)
    CREDIT("credit", 0.30),     // 30% - Deposits, refunds ($10-$10,000)
    TRANSFER("transfer", 0.20), // 20% - P2P transfers, bill payments ($50-$5,000)
    PAYMENT("payment", 0.10);   // 10% - Merchant payments ($5-$1,000)

    private final String value;
    private final double probability;

    TransactionType(String value, double probability) {
        this.value = value;
        this.probability = probability;
    }

    public String getValue() {
        return value;
    }

    public double getProbability() {
        return probability;
    }

    /**
     * Get amount range for this transaction type
     */
    public double[] getAmountRange() {
        switch (this) {
            case DEBIT:
                return new double[]{1.0, 500.0};
            case CREDIT:
                return new double[]{10.0, 10000.0};
            case TRANSFER:
                return new double[]{50.0, 5000.0};
            case PAYMENT:
                return new double[]{5.0, 1000.0};
            default:
                return new double[]{1.0, 1000.0};
        }
    }
}
