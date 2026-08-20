package com.example.requestreply.core;

import com.example.requestreply.api.RequestReplyLogger;
import com.example.requestreply.exception.RequestTimeoutException;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Periodically fails and evicts pending requests whose deadline has passed.
 *
 * <p>This is what bounds the in-memory store: without it, a reply that never arrives
 * (replier down, credentials changed mid-flight, network partition) would leak a
 * future and a map entry forever.
 */
public class TimeoutReaper implements AutoCloseable {

    private final CorrelationStore store;
    private final RequestReplyLogger logger;
    private final long sweepIntervalMs;
    private final ScheduledExecutorService scheduler;

    public TimeoutReaper(CorrelationStore store, RequestReplyLogger logger, long sweepIntervalMs) {
        this.store = store;
        this.logger = logger;
        this.sweepIntervalMs = Math.max(50, sweepIntervalMs);
        this.scheduler = Executors.newSingleThreadScheduledExecutor(namedDaemonFactory());
    }

    public void start() {
        scheduler.scheduleWithFixedDelay(this::sweep, sweepIntervalMs, sweepIntervalMs, TimeUnit.MILLISECONDS);
    }

    /** Package-visible so tests can trigger a deterministic sweep. */
    void sweep() {
        long now = System.currentTimeMillis();
        for (PendingRequest pr : store.pending()) {
            if (pr.isExpired(now)) {
                // remove() is atomic: whoever removes first owns completion, so a reply
                // arriving in the same instant can't double-complete the future.
                store.remove(pr.getCorrelationId()).ifPresent(owned -> {
                    logger.onTimeout(owned.getCorrelationId(), owned.getRequestTopic());
                    owned.getFuture().completeExceptionally(new RequestTimeoutException(
                            owned.getCorrelationId(), owned.getRequestTopic(), owned.getTimeoutMs()));
                });
            }
        }
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }

    private static ThreadFactory namedDaemonFactory() {
        AtomicInteger n = new AtomicInteger();
        return r -> {
            Thread t = new Thread(r, "rr-timeout-reaper-" + n.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
    }
}
