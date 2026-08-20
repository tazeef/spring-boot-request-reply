package com.example.requestreply.support;

import com.example.requestreply.api.RequestReplyLogger;
import com.example.requestreply.api.RequestReplyMessage;

/** Silent logger for tests. */
public class NoOpLogger implements RequestReplyLogger {
    @Override public void onRequestSent(String requestTopic, RequestReplyMessage request) { }
    @Override public void onReplyReceived(RequestReplyMessage reply) { }
    @Override public void onReplyUncorrelated(String correlationId) { }
    @Override public void onTimeout(String correlationId, String requestTopic) { }
    @Override public void onTransportEvent(String event, String detail) { }
}
