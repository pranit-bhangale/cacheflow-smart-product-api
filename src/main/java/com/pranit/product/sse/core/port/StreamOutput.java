package com.pranit.product.sse.core.port;

import com.pranit.product.sse.api.StreamingState;

import java.io.IOException;

/**
 * Outbound port for writing SSE frames. Called exclusively by the writer virtual thread.
 *
 * @param <E> event payload type
 */
public interface StreamOutput<E> {

    default void opened() throws IOException {
    }

    default void stateChanged(StreamingState state) throws IOException {
    }

    void data(E event) throws IOException;

    void heartbeat() throws IOException;

    void done() throws IOException;

    void failed() throws IOException;

    void close();
}
