package com.example.requestreply.exception;

/** Base type for all request/reply framework failures. */
public class RequestReplyException extends RuntimeException {

    public RequestReplyException(String message) {
        super(message);
    }

    public RequestReplyException(String message, Throwable cause) {
        super(message, cause);
    }
}
