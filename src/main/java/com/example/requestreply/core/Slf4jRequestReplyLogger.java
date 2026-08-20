package com.example.requestreply.core;

import com.example.requestreply.api.RequestReplyLogger;
import com.example.requestreply.api.RequestReplyMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Default {@link RequestReplyLogger} that logs via SLF4J at debug/warn. */
public class Slf4jRequestReplyLogger implements RequestReplyLogger {

    private static final Logger log = LoggerFactory.getLogger("com.example.requestreply");

    @Override
    public void onRequestSent(String requestTopic, RequestReplyMessage request) {
        log.debug("request sent topic='{}' correlationId={}", requestTopic, request.getCorrelationId());
    }

    @Override
    public void onReplyReceived(RequestReplyMessage reply) {
        log.debug("reply received correlationId={} error={}", reply.getCorrelationId(), reply.isError());
    }

    @Override
    public void onReplyUncorrelated(String correlationId) {
        // Common and benign after a timeout or a reply landing on the wrong instance.
        log.warn("reply could not be correlated correlationId={} (timed out, duplicate, or wrong instance)",
                correlationId);
    }

    @Override
    public void onTimeout(String correlationId, String requestTopic) {
        log.warn("request timed out correlationId={} topic='{}'", correlationId, requestTopic);
    }

    @Override
    public void onTransportEvent(String event, String detail) {
        log.info("transport event={} detail={}", event, detail);
    }
}
