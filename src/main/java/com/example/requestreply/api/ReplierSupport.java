package com.example.requestreply.api;

import com.example.requestreply.transport.RequestReplyTransport;

import java.util.function.Function;

/**
 * Replier-side helper. Repliers do not strictly need the framework (they may consume
 * requests via their own bindings), but this wraps the two things that are easy to get
 * wrong: copying the request's correlation id onto the reply, and sending the reply to
 * the request's {@code replyTo} destination. It also converts a thrown exception into a
 * forwarded error reply so the requester fails fast instead of timing out.
 */
public class ReplierSupport {

    private final RequestReplyTransport transport;
    private final RequestReplyLogger logger;

    public ReplierSupport(RequestReplyTransport transport, RequestReplyLogger logger) {
        this.transport = transport;
        this.logger = logger;
    }

    /**
     * Subscribes to {@code requestTopic} and, for each request, applies {@code handler}
     * and sends the produced reply back to the requester. Exceptions thrown by the
     * handler are forwarded as error replies.
     */
    public void handle(String requestTopic, Function<RequestReplyMessage, RequestReplyMessage> handler) {
        transport.subscribeRequests(requestTopic, request -> {
            RequestReplyMessage reply;
            try {
                RequestReplyMessage produced = handler.apply(request);
                reply = (produced != null) ? produced : request.newReply();
            } catch (RuntimeException ex) {
                reply = request.newReply().asError(ex.getMessage());
            }
            send(request, reply);
        });
    }

    /** Sends {@code reply} back to {@code request}'s reply destination, fixing up correlation. */
    public void send(RequestReplyMessage request, RequestReplyMessage reply) {
        reply.setCorrelationId(request.getCorrelationId());
        String destination = request.getReplyTo();
        if (destination == null || destination.isBlank()) {
            logger.onReplyUncorrelated(request.getCorrelationId());
            return;
        }
        transport.publish(destination, reply);
    }
}
