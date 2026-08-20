package com.example.requestreply.core;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** Thread-safe in-memory {@link CorrelationStore} backed by a {@link ConcurrentHashMap}. */
public class InMemoryCorrelationStore implements CorrelationStore {

    private final ConcurrentHashMap<String, PendingRequest> byId = new ConcurrentHashMap<>();

    @Override
    public void register(PendingRequest request) {
        byId.put(request.getCorrelationId(), request);
    }

    @Override
    public Optional<PendingRequest> remove(String correlationId) {
        if (correlationId == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(byId.remove(correlationId));
    }

    @Override
    public Optional<PendingRequest> get(String correlationId) {
        if (correlationId == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(byId.get(correlationId));
    }

    @Override
    public Collection<PendingRequest> pending() {
        return List.copyOf(byId.values());
    }

    @Override
    public int size() {
        return byId.size();
    }
}
