package com.blinkut.checkout.domain;

public enum OrderStatus {
    RESERVATION_PENDING,
    PAYMENT_PENDING,
    PAYMENT_SUCCEEDED,
    CONFIRMATION_PENDING,
    CONFIRMED,
    COMPENSATION_PENDING,
    FAILED,
    EXPIRED
}
