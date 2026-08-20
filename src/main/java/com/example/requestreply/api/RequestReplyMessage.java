package com.example.requestreply.api;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Transport-neutral representation of a request or a reply.
 *
 * <p>The framework treats the payload as opaque bytes; callers are free to layer
 * JSON/Avro/etc. on top. Correlation and routing fields are managed by the
 * framework and normally should not be set by application code on the request side.
 */
public final class RequestReplyMessage {

    private byte[] payload;
    private String correlationId;
    private String replyTo;
    private String contentType = "application/json";
    private final Map<String, String> headers = new LinkedHashMap<>();

    /** Error-forwarding fields: a replier can signal a failure back to the requester. */
    private boolean error;
    private String errorMessage;

    public RequestReplyMessage() {
    }

    public RequestReplyMessage(byte[] payload) {
        this.payload = payload;
    }

    public static RequestReplyMessage of(String text) {
        return new RequestReplyMessage(text == null ? null : text.getBytes(StandardCharsets.UTF_8));
    }

    public static RequestReplyMessage of(byte[] payload) {
        return new RequestReplyMessage(payload);
    }

    public byte[] getPayload() {
        return payload;
    }

    public RequestReplyMessage setPayload(byte[] payload) {
        this.payload = payload;
        return this;
    }

    public String getPayloadAsString() {
        return payload == null ? null : new String(payload, StandardCharsets.UTF_8);
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public RequestReplyMessage setCorrelationId(String correlationId) {
        this.correlationId = correlationId;
        return this;
    }

    public String getReplyTo() {
        return replyTo;
    }

    public RequestReplyMessage setReplyTo(String replyTo) {
        this.replyTo = replyTo;
        return this;
    }

    public String getContentType() {
        return contentType;
    }

    public RequestReplyMessage setContentType(String contentType) {
        this.contentType = contentType;
        return this;
    }

    public Map<String, String> getHeaders() {
        return headers;
    }

    public RequestReplyMessage addHeader(String key, String value) {
        this.headers.put(key, value);
        return this;
    }

    public boolean isError() {
        return error;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    /** Marks this message as an error reply carrying the given description. */
    public RequestReplyMessage asError(String errorMessage) {
        this.error = true;
        this.errorMessage = errorMessage;
        return this;
    }

    /**
     * Builds a reply skeleton for this (request) message: copies the correlation id
     * and points the reply at this request's {@code replyTo} destination.
     */
    public RequestReplyMessage newReply() {
        return new RequestReplyMessage()
                .setCorrelationId(this.correlationId)
                .setReplyTo(this.replyTo)
                .setContentType(this.contentType);
    }

    public Map<String, String> headersView() {
        return Collections.unmodifiableMap(headers);
    }

    @Override
    public String toString() {
        return "RequestReplyMessage{" +
                "correlationId='" + correlationId + '\'' +
                ", replyTo='" + replyTo + '\'' +
                ", contentType='" + contentType + '\'' +
                ", error=" + error +
                ", payloadBytes=" + (payload == null ? 0 : payload.length) +
                '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RequestReplyMessage that)) {
            return false;
        }
        return error == that.error
                && Objects.equals(correlationId, that.correlationId)
                && Objects.equals(replyTo, that.replyTo)
                && Objects.equals(contentType, that.contentType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(correlationId, replyTo, contentType, error);
    }
}
