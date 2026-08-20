package com.example.requestreply.exception;

/** Thrown when the underlying messaging transport fails (connect, publish, subscribe). */
public class TransportException extends RequestReplyException {

    public TransportException(String message) {
        super(message);
    }

    public TransportException(String message, Throwable cause) {
        super(message, cause);
    }
}
