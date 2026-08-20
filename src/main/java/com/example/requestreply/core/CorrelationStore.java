package com.example.requestreply.core;

import java.util.Collection;
import java.util.Optional;

/**
 * Stores in-flight requests keyed by correlation id. This implementation family is
 * in-memory (see {@link InMemoryCorrelationStore}); combined with hostname-scoped
 * reply topics it correlates replies back to the issuing instance.
 *
 * <p><b>Limitation (inherited by design):</b> because state lives in the requesting
 * process, a request is lost if that instance dies before the reply arrives. A
 * distributed implementation (e.g. Redis) could be dropped in behind this interface
 * to make it fail-safe; see the README.
 */
public interface CorrelationStore {

    void register(PendingRequest request);

    /** Atomically removes and returns the pending request for a correlation id, if present. */
    Optional<PendingRequest> remove(String correlationId);

    Optional<PendingRequest> get(String correlationId);

    /** Snapshot of all pending requests, used by the timeout reaper. */
    Collection<PendingRequest> pending();

    int size();
}
