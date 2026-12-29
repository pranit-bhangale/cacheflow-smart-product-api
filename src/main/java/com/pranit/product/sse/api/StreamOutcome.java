package com.pranit.product.sse.api;

/**
 * Terminal outcome of an SSE streaming session.
 */
public enum StreamOutcome {
    /**
     * Upstream source finished normally and the terminal {@code done} event was sent.
     */
    COMPLETED,

    /**
     * Upstream source threw an error and the terminal {@code stream-error} event was sent.
     */
    FAILED,

    /**
     * Session was stopped by the client, server shutdown, timeout, or explicit stop request.
     */
    CANCELLED
}
