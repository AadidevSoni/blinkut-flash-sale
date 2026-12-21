package com.blinkut.checkout.domain;

public class CheckoutConflictException extends RuntimeException {
    public CheckoutConflictException(String message) {
        super(message);
    }
}
