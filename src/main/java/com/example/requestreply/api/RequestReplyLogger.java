package com.example.requestreply.api;

/**
 * Pluggable logging hook so applications can trace request/reply flow (or redact it)
 * without the framework hard-coding a logging policy. Provide a bean to override
 * {@link com.example.requestreply.core.Slf4jRequestReplyLogger}.
 */
public interface RequestReplyLogger {

    void onRequestSent(String requestTopic, RequestReplyMessage request);

    void onReplyReceived(RequestReplyMessage reply);

    void onReplyUncorrelated(String correlationId);

    void onTimeout(String correlationId, String requestTopic);

    void onTransportEvent(String event, String detail);
}
