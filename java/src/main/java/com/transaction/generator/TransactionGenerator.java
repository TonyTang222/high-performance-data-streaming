package com.transaction.generator;

import com.transaction.model.Transaction;
import com.transaction.model.TransactionMetadata;
import com.transaction.model.TransactionStatus;
import com.transaction.model.TransactionType;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Thread-safe transaction generator
 * Generates realistic transaction records matching Python producer schema
 */
public class TransactionGenerator {
    private final int numAccounts;
    private final int numMerchants;
    private final String[] currencies;
    private final String[] channels = {"mobile", "web", "atm", "pos"};
    private final String[] paymentMethods = {"card", "bank_transfer", "digital_wallet"};

    private static final DateTimeFormatter TIMESTAMP_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");

    public TransactionGenerator(int numAccounts, int numMerchants, String[] currencies) {
        this.numAccounts = numAccounts;
        this.numMerchants = numMerchants;
        this.currencies = currencies;
    }

    /**
     * Generate a single transaction with realistic data
     * Thread-safe using ThreadLocalRandom
     */
    public Transaction generateTransaction() {
        Random random = ThreadLocalRandom.current();

        // Generate IDs
        String transactionId = UUID.randomUUID().toString();
        String timestamp = LocalDateTime.now().format(TIMESTAMP_FORMATTER);
        String accountId = generateAccountId(random);
        String merchantId = generateMerchantId(random);
        String currency = currencies[random.nextInt(currencies.length)];

        // Select transaction type based on probability distribution
        TransactionType type = selectTransactionType(random);
        TransactionStatus status = selectStatus(random);

        // Generate amount based on transaction type
        double amount = generateAmount(random, type);

        // Generate metadata
        TransactionMetadata metadata = generateMetadata(random, type);

        Transaction transaction = new Transaction();
        transaction.setTransactionId(transactionId);
        transaction.setTimestamp(timestamp);
        transaction.setAccountId(accountId);
        transaction.setTransactionType(type.getValue());
        transaction.setAmount(Math.round(amount * 100.0) / 100.0);  // Round to 2 decimal places
        transaction.setCurrency(currency);
        transaction.setMerchantId(merchantId);
        transaction.setStatus(status.getValue());
        transaction.setMetadata(metadata);

        return transaction;
    }

    /**
     * Generate account ID: acc_00012345 (8 digits zero-padded)
     */
    private String generateAccountId(Random random) {
        int accountNum = random.nextInt(numAccounts) + 1;
        return String.format("acc_%08d", accountNum);
    }

    /**
     * Generate merchant ID: merch_000001 to merch_010000 (6 digits zero-padded)
     * Matches Python producer schema
     */
    private String generateMerchantId(Random random) {
        int merchantNum = random.nextInt(numMerchants) + 1;
        return String.format("merch_%06d", merchantNum);
    }

    /**
     * Select transaction type based on probability distribution
     * Debit: 40%, Credit: 30%, Transfer: 20%, Payment: 10%
     */
    private TransactionType selectTransactionType(Random random) {
        double r = random.nextDouble();
        double cumulative = 0.0;

        for (TransactionType type : TransactionType.values()) {
            cumulative += type.getProbability();
            if (r <= cumulative) {
                return type;
            }
        }
        return TransactionType.DEBIT;  // Fallback
    }

    /**
     * Select status based on probability distribution
     * Completed: 90%, Pending: 8%, Failed: 2%
     */
    private TransactionStatus selectStatus(Random random) {
        double r = random.nextDouble();
        double cumulative = 0.0;

        for (TransactionStatus status : TransactionStatus.values()) {
            cumulative += status.getProbability();
            if (r <= cumulative) {
                return status;
            }
        }
        return TransactionStatus.COMPLETED;  // Fallback
    }

    /**
     * Generate amount based on transaction type ranges
     */
    private double generateAmount(Random random, TransactionType type) {
        double[] range = type.getAmountRange();
        double min = range[0];
        double max = range[1];
        return min + (max - min) * random.nextDouble();
    }

    /**
     * Generate metadata with channel, device, IP, and type-specific fields
     */
    private TransactionMetadata generateMetadata(Random random, TransactionType type) {
        String channel = channels[random.nextInt(channels.length)];
        String deviceId = "device_" + (random.nextInt(100000));
        String ipAddress = generateIpAddress(random);

        TransactionMetadata metadata = new TransactionMetadata(channel, deviceId, ipAddress);

        // Add type-specific metadata
        if (type == TransactionType.TRANSFER) {
            metadata.setDestinationAccount(generateAccountId(random));
        } else if (type == TransactionType.PAYMENT) {
            metadata.setPaymentMethod(paymentMethods[random.nextInt(paymentMethods.length)]);
        }

        return metadata;
    }

    /**
     * Generate random IPv4 address
     */
    private String generateIpAddress(Random random) {
        return (random.nextInt(256)) + "." +
               (random.nextInt(256)) + "." +
               (random.nextInt(256)) + "." +
               (random.nextInt(256));
    }
}
