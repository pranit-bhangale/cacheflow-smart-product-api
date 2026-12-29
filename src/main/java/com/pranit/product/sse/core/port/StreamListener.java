package com.pranit.product.sse.core.port;

import com.pranit.product.sse.api.StreamOutcome;

/**
 * Observer port for stream lifecycle and throughput events.
 * Implementations must be fast and non-blocking.
 */
public interface StreamListener {

    StreamListener NONE = new StreamListener() {
    };

    default void opened() {
    }

    default void produced(long sequence) {
    }

    default void consumed(long sequence) {
    }

    default void paused() {
    }

    default void resumed() {
    }

    default void stopped() {
    }

    default void closed(StreamOutcome outcome, long produced, long consumed) {
    }
}
