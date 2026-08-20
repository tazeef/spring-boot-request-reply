package com.example.requestreply.exception;

/** Thrown (as the future's cause) when no reply is correlated before the deadline. */
public class RequestTimeoutException extends RequestReplyException {

    private final String correlationId;

    public RequestTimeoutException(String correlationId, String requestTopic, long timeoutMs) {
        super("No reply for correlationId=" + correlationId + " on topic '" + requestTopic
                + "' within " + timeoutMs + "ms");
        this.correlationId = correlationId;
    }

    public String getCorrelationId() {
        return correlationId;
    }
}
