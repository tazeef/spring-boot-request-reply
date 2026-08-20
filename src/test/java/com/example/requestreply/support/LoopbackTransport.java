package com.example.requestreply.support;

import com.example.requestreply.api.RequestReplyMessage;
import com.example.requestreply.transport.RequestReplyTransport;
import com.example.requestreply.transport.SolaceTopicMatcher;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

/**
 * In-memory {@link RequestReplyTransport} for tests. Routes published messages to the
 * reply listener or to registered request handlers using the same topic-matching rules
 * as Solace, so the core correlation logic is exercised without a broker.
 *
 * <p>Delivery is dispatched on a background executor to mimic real async messaging
 * (and to keep the reaper meaningful). Set {@link #dropRequests} to simulate a replier
 * that never answers, driving the timeout path.
 */
public class LoopbackTransport implements RequestReplyTransport {

    private final String replyTopic;
    private final ExecutorService dispatch = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "loopback-dispatch");
        t.setDaemon(true);
        return t;
    });
    private final CopyOnWriteArrayList<Sub> requestSubs = new CopyOnWriteArrayList<>();

    private volatile Consumer<RequestReplyMessage> replyListener;
    private volatile boolean started;

    /** When true, request messages are silently dropped (no reply is ever produced). */
    public volatile boolean dropRequests;

    public LoopbackTransport(String replyTopic) {
        this.replyTopic = replyTopic;
    }

    @Override
    public void start() {
        started = true;
    }

    @Override
    public void stop() {
        started = false;
        dispatch.shutdownNow();
    }

    @Override
    public boolean isConnected() {
        return started;
    }

    @Override
    public String replyTopic() {
        return replyTopic;
    }

    @Override
    public void publish(String topic, RequestReplyMessage message) {
        if (SolaceTopicMatcher.matches(replyTopic, topic)) {
            Consumer<RequestReplyMessage> l = replyListener;
            if (l != null) {
                dispatch.execute(() -> l.accept(copy(message)));
            }
            return;
        }
        if (dropRequests) {
            return;
        }
        for (Sub s : requestSubs) {
            if (SolaceTopicMatcher.matches(s.topic, topic)) {
                dispatch.execute(() -> s.handler.accept(copy(message)));
                return;
            }
        }
    }

    @Override
    public void setReplyListener(Consumer<RequestReplyMessage> listener) {
        this.replyListener = listener;
    }

    @Override
    public void subscribeRequests(String requestTopic, Consumer<RequestReplyMessage> handler) {
        requestSubs.add(new Sub(requestTopic, handler));
    }

    /** Defensive copy so handlers can mutate their message without affecting others. */
    private static RequestReplyMessage copy(RequestReplyMessage in) {
        RequestReplyMessage out = new RequestReplyMessage(in.getPayload())
                .setCorrelationId(in.getCorrelationId())
                .setReplyTo(in.getReplyTo())
                .setContentType(in.getContentType());
        in.getHeaders().forEach(out::addHeader);
        if (in.isError()) {
            out.asError(in.getErrorMessage());
        }
        return out;
    }

    private record Sub(String topic, Consumer<RequestReplyMessage> handler) {
    }
}
