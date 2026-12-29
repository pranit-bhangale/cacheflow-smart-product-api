package com.pranit.product.sse.api;

/**
 * Delivery backpressure mode for an SSE streaming session.
 */
public enum DeliveryMode {
    /**
     * Strict 1-in-flight lockstep handoff: the producer never reads item {@code k + 1}
     * until item {@code k} has finished being written to the client.
     */
    STRICT,

    /**
     * Bounded read-ahead buffer: the producer may read up to {@code queueCapacity} items
     * ahead of the writer to absorb bursty upstream reads or transient network latency.
     */
    BUFFERED
}
