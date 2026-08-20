package com.example.requestreply.core;

import com.example.requestreply.api.RequestReplyLogger;
import com.example.requestreply.api.RequestReplyMessage;
import com.example.requestreply.api.RequestReplyService;
import com.example.requestreply.exception.RemoteErrorException;
import com.example.requestreply.exception.TransportException;
import com.example.requestreply.transport.RequestReplyTransport;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Transport-agnostic implementation of {@link RequestReplyService}.
 *
 * <p>Flow: assign a correlation id and this instance's reply topic → register the
 * pending future in the {@link CorrelationStore} → publish → return the future.
 * Replies arrive asynchronously on the reply topic and are matched back to the
 * waiting future by correlation id in {@link #onReply}. A {@link TimeoutReaper}
 * fails any future whose deadline passes.
 */
public class DefaultRequestReplyService implements RequestReplyService, AutoCloseable {

    private final RequestReplyTransport transport;
    private final CorrelationStore store;
    private final ReplyAddressProvider replyAddressProvider;
    private final RequestReplyLogger logger;
    private final TimeoutReaper reaper;

    private volatile boolean started;

    public DefaultRequestReplyService(RequestReplyTransport transport,
                                      CorrelationStore store,
                                      ReplyAddressProvider replyAddressProvider,
                                      RequestReplyLogger logger,
                                      TimeoutReaper reaper) {
        this.transport = transport;
        this.store = store;
        this.replyAddressProvider = replyAddressProvider;
        this.logger = logger;
        this.reaper = reaper;
    }

    /** Wires the reply listener, connects the transport, and starts the reaper. */
    public synchronized void start() {
        if (started) {
            return;
        }
        transport.setReplyListener(this::onReply);
        transport.start();
        reaper.start();
        started = true;
        logger.onTransportEvent("STARTED", "replyTopic=" + replyAddressProvider.replyTopic());
    }

    @Override
    public CompletableFuture<RequestReplyMessage> requestReply(String requestTopic,
                                                               RequestReplyMessage request,
                                                               Duration timeout) {
        if (requestTopic == null || requestTopic.isBlank()) {
            return failedFuture(new IllegalArgumentException("requestTopic must not be blank"));
        }
        if (request == null) {
            return failedFuture(new IllegalArgumentException("request must not be null"));
        }
        long timeoutMs = timeout == null ? 0 : timeout.toMillis();
        if (timeoutMs <= 0) {
            return failedFuture(new IllegalArgumentException("timeout must be positive"));
        }

        String correlationId = request.getCorrelationId() != null
                ? request.getCorrelationId()
                : UUID.randomUUID().toString();
        request.setCorrelationId(correlationId);
        // Always route replies to this instance's own topic.
        request.setReplyTo(replyAddressProvider.replyTopic());

        CompletableFuture<RequestReplyMessage> future = new CompletableFuture<>();
        long deadline = System.currentTimeMillis() + timeoutMs;
        store.register(new PendingRequest(correlationId, requestTopic, deadline, timeoutMs, future));

        try {
            transport.publish(requestTopic, request);
            logger.onRequestSent(requestTopic, request);
        } catch (RuntimeException ex) {
            // Publishing failed — don't leak the pending entry.
            store.remove(correlationId);
            future.completeExceptionally(
                    new TransportException("Failed to publish request to '" + requestTopic + "'", ex));
        }
        return future;
    }

    /** Callback invoked by the transport for every message on the reply topic. */
    public void onReply(RequestReplyMessage reply) {
        String correlationId = reply.getCorrelationId();
        logger.onReplyReceived(reply);

        PendingRequest pending = store.remove(correlationId).orElse(null);
        if (pending == null) {
            // Late reply (already timed out), duplicate, or a reply for a different instance.
            logger.onReplyUncorrelated(correlationId);
            return;
        }
        if (reply.isError()) {
            pending.getFuture().completeExceptionally(
                    new RemoteErrorException(correlationId, reply.getErrorMessage()));
        } else {
            pending.getFuture().complete(reply);
        }
    }

    public String replyTopic() {
        return replyAddressProvider.replyTopic();
    }

    @Override
    public synchronized void close() {
        if (!started) {
            return;
        }
        reaper.close();
        transport.stop();
        started = false;
    }

    private static <T> CompletableFuture<T> failedFuture(Throwable t) {
        CompletableFuture<T> f = new CompletableFuture<>();
        f.completeExceptionally(t);
        return f;
    }
}
