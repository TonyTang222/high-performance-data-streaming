package com.transaction.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Transaction metadata
 * Contains additional context about the transaction
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public class TransactionMetadata {
    @JsonProperty("channel")
    private String channel;  // mobile, web, atm, pos

    @JsonProperty("device_id")
    private String deviceId;  // device_XXXXX

    @JsonProperty("ip_address")
    private String ipAddress;  // IPv4 address

    @JsonProperty("destination_account")
    private String destinationAccount;  // For transfer transactions only

    @JsonProperty("payment_method")
    private String paymentMethod;  // For payment transactions only (card, bank_transfer, digital_wallet)

    // Constructors
    public TransactionMetadata() {
    }

    public TransactionMetadata(String channel, String deviceId, String ipAddress) {
        this.channel = channel;
        this.deviceId = deviceId;
        this.ipAddress = ipAddress;
    }

    // Getters and Setters
    public String getChannel() {
        return channel;
    }

    public void setChannel(String channel) {
        this.channel = channel;
    }

    public String getDeviceId() {
        return deviceId;
    }

    public void setDeviceId(String deviceId) {
        this.deviceId = deviceId;
    }

    public String getIpAddress() {
        return ipAddress;
    }

    public void setIpAddress(String ipAddress) {
        this.ipAddress = ipAddress;
    }

    public String getDestinationAccount() {
        return destinationAccount;
    }

    public void setDestinationAccount(String destinationAccount) {
        this.destinationAccount = destinationAccount;
    }

    public String getPaymentMethod() {
        return paymentMethod;
    }

    public void setPaymentMethod(String paymentMethod) {
        this.paymentMethod = paymentMethod;
    }
}
