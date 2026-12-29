package com.pranit.product.sse.observability;

import com.pranit.product.sse.api.StreamOutcome;
import com.pranit.product.sse.core.port.StreamListener;

import java.util.List;
import java.util.Objects;

/**
 * Composite listener that fans out lifecycle events to multiple non-blocking {@link StreamListener}s.
 */
public final class CompositeStreamListener implements StreamListener {

    private final List<StreamListener> listeners;

    public CompositeStreamListener(List<StreamListener> listeners) {
        Objects.requireNonNull(listeners, "listeners must not be null");
        this.listeners = List.copyOf(listeners);
    }

    public static StreamListener of(StreamListener... listeners) {
        return new CompositeStreamListener(List.of(listeners));
    }

    @Override
    public void opened() {
        for (StreamListener l : listeners) {
            l.opened();
        }
    }

    @Override
    public void produced(long sequence) {
        for (StreamListener l : listeners) {
            l.produced(sequence);
        }
    }

    @Override
    public void consumed(long sequence) {
        for (StreamListener l : listeners) {
            l.consumed(sequence);
        }
    }

    @Override
    public void paused() {
        for (StreamListener l : listeners) {
            l.paused();
        }
    }

    @Override
    public void resumed() {
        for (StreamListener l : listeners) {
            l.resumed();
        }
    }

    @Override
    public void stopped() {
        for (StreamListener l : listeners) {
            l.stopped();
        }
    }

    @Override
    public void closed(StreamOutcome outcome, long produced, long consumed) {
        for (StreamListener l : listeners) {
            l.closed(outcome, produced, consumed);
        }
    }
}
