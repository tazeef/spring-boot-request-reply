package com.example.requestreply.transport;

import com.example.requestreply.api.RequestReplyMessage;

import java.util.function.Consumer;

/**
 * Abstraction over the messaging system. Keeping the framework's correlation logic
 * behind this interface lets the same {@code DefaultRequestReplyService} run over
 * Solace (production) or an in-memory loopback (tests), and isolates all
 * connection/reconnect concerns in one place.
 */
public interface RequestReplyTransport {

    /** Connects and begins consuming replies on {@link #replyTopic()}. Idempotent. */
    void start();

    /** Disconnects and releases resources. Idempotent. */
    void stop();

    /** @return true when the transport currently has a live connection. */
    boolean isConnected();

    /**
     * The unique, instance-scoped topic this process listens on for replies.
     * Includes the hostname so a broker routes replies back to the exact instance
     * that issued the request (required because correlation state is in-memory).
     */
    String replyTopic();

    /** Publishes a message to an arbitrary topic (used for both requests and replies). */
    void publish(String topic, RequestReplyMessage message);

    /**
     * Registers the callback invoked for every message arriving on {@link #replyTopic()}.
     * Set once, before {@link #start()}.
     */
    void setReplyListener(Consumer<RequestReplyMessage> listener);

    /**
     * Convenience for the replier side: subscribe to a request topic and dispatch each
     * inbound request to {@code handler}. Optional — repliers may instead consume requests
     * through their own Spring Cloud Stream / JMS bindings.
     */
    void subscribeRequests(String requestTopic, Consumer<RequestReplyMessage> handler);
}
