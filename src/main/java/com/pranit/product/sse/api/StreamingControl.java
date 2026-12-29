package com.pranit.product.sse.api;

import java.util.Optional;

/**
 * Segregated API for controlling and inspecting active SSE streaming sessions.
 */
public interface StreamingControl {

    /**
     * Pauses reading and delivery for the given active stream without closing it.
     * Heartbeats continue while paused, and buffered/remaining items are preserved in order.
     */
    boolean pause(String streamId);

    /**
     * Resumes a paused stream from the exact remaining queued and unread items.
     */
    boolean resume(String streamId);

    /**
     * Permanently stops and closes the given active stream.
     */
    boolean stop(String streamId);

    /**
     * Returns the current lifecycle state of the given active stream, if still registered.
     */
    Optional<StreamingState> state(String streamId);

    /**
     * Returns the number of currently active SSE sessions.
     */
    int activeStreams();
}
