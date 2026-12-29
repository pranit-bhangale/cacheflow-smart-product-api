package com.pranit.product.sse.api;

/**
 * Unified facade combining {@link StreamingFactory} and {@link StreamingControl}.
 * Callers that only start streams or only control sessions may depend on the segregated interfaces directly.
 */
public interface Streamer extends StreamingFactory, StreamingControl {
}
