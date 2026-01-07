package com.transaction.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Transaction POJO matching the Python producer schema
 * Represents a financial transaction record
 */
public class Transaction {
    @JsonProperty("transaction_id")
    private String transactionId;  // UUID v4

    @JsonProperty("timestamp")
    private String timestamp;  // ISO 8601 with microseconds

    @JsonProperty("account_id")
    private String accountId;  // acc_XXXXXXXX

    @JsonProperty("transaction_type")
    private String transactionType;  // debit, credit, transfer, payment

    @JsonProperty("amount")
    private double amount;  // Transaction amount

    @JsonProperty("currency")
    private String currency;  // USD, EUR, GBP, JPY, AUD

    @JsonProperty("merchant_id")
    private String merchantId;  // merch_XXXXXX

    @JsonProperty("status")
    private String status;  // completed, pending, failed

    @JsonProperty("metadata")
    private TransactionMetadata metadata;  // Additional context

    // Constructors
    public Transaction() {
    }

    public Transaction(String transactionId, String timestamp, String accountId,
                       String transactionType, double amount, String currency,
                       String merchantId, String status, TransactionMetadata metadata) {
        this.transactionId = transactionId;
        this.timestamp = timestamp;
        this.accountId = accountId;
        this.transactionType = transactionType;
        this.amount = amount;
        this.currency = currency;
        this.merchantId = merchantId;
        this.status = status;
        this.metadata = metadata;
    }

    // Getters and Setters
    public String getTransactionId() {
        return transactionId;
    }

    public void setTransactionId(String transactionId) {
        this.transactionId = transactionId;
    }

    public String getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public String getTransactionType() {
        return transactionType;
    }

    public void setTransactionType(String transactionType) {
        this.transactionType = transactionType;
    }

    public double getAmount() {
        return amount;
    }

    public void setAmount(double amount) {
        this.amount = amount;
    }

    public String getCurrency() {
        return currency;
    }

    public void setCurrency(String currency) {
        this.currency = currency;
    }

    public String getMerchantId() {
        return merchantId;
    }

    public void setMerchantId(String merchantId) {
        this.merchantId = merchantId;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public TransactionMetadata getMetadata() {
        return metadata;
    }

    public void setMetadata(TransactionMetadata metadata) {
        this.metadata = metadata;
    }

    @Override
    public String toString() {
        return "Transaction{" +
                "transactionId='" + transactionId + '\'' +
                ", accountId='" + accountId + '\'' +
                ", type='" + transactionType + '\'' +
                ", amount=" + amount +
                ", currency='" + currency + '\'' +
                ", merchant='" + merchantId + '\'' +
                ", status='" + status + '\'' +
                '}';
    }
}
