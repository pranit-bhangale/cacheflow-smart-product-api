package com.pranit.product.sse.web;

import com.pranit.product.sse.core.lifecycle.StreamingSession;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe registry of currently active SSE sessions indexed by {@code streamId}.
 */
public final class StreamRegistry {

    private final ConcurrentHashMap<String, StreamingSession<?, ?>> sessions = new ConcurrentHashMap<>();

    public void register(String streamId, StreamingSession<?, ?> session) {
        Objects.requireNonNull(streamId, "streamId must not be null");
        Objects.requireNonNull(session, "session must not be null");
        sessions.put(streamId, session);
    }

    public Optional<StreamingSession<?, ?>> find(String streamId) {
        Objects.requireNonNull(streamId, "streamId must not be null");
        return Optional.ofNullable(sessions.get(streamId));
    }

    public void remove(String streamId) {
        Objects.requireNonNull(streamId, "streamId must not be null");
        sessions.remove(streamId);
    }

    public int size() {
        return sessions.size();
    }
}
