package com.blinkut.checkout.domain;

public class TransientDownstreamException extends RuntimeException {
    public TransientDownstreamException(String message, Throwable cause) {
        super(message, cause);
    }

    public TransientDownstreamException(String message) {
        super(message);
    }
}
