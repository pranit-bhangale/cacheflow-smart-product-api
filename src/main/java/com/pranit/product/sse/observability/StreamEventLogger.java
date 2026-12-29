package com.pranit.product.sse.observability;

import com.pranit.product.sse.api.DeliveryMode;
import com.pranit.product.sse.api.StreamOutcome;
import com.pranit.product.sse.core.port.StreamListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

import java.util.Objects;

/**
 * Structured SLF4J lifecycle and optional per-item logger for SSE streams.
 * Logs stream name, id, mode, thread, stage, pending count, and duration.
 */
public final class StreamEventLogger implements StreamListener {

    private static final Logger LOG = LoggerFactory.getLogger("sse.stream");

    private final String streamId;
    private final String name;
    private final DeliveryMode mode;
    private final boolean logItems;
    private final long startedAtNanos = System.nanoTime();

    public StreamEventLogger(String streamId, String name, DeliveryMode mode, boolean logItems) {
        this.streamId = Objects.requireNonNull(streamId, "streamId must not be null");
        this.name = Objects.requireNonNull(name, "name must not be null");
        this.mode = Objects.requireNonNull(mode, "mode must not be null");
        this.logItems = logItems;
    }

    @Override
    public void opened() {
        LOG.info("[{}] [thread={}] [stage=LIFECYCLE] OPENED", context(), thread());
    }

    @Override
    public void produced(long sequence) {
        if (logItems) {
            LOG.debug("[{}] [thread={}] [stage=PRODUCER] PRODUCED event={}", context(), thread(), sequence);
        }
    }

    @Override
    public void consumed(long sequence) {
        if (logItems) {
            LOG.debug("[{}] [thread={}] [stage=CONSUMER] CONSUMED event={}", context(), thread(), sequence);
        }
    }

    @Override
    public void paused() {
        LOG.info("[{}] [thread={}] [stage=LIFECYCLE] PAUSED", context(), thread());
    }

    @Override
    public void resumed() {
        LOG.info("[{}] [thread={}] [stage=LIFECYCLE] RESUMED", context(), thread());
    }

    @Override
    public void stopped() {
        LOG.info("[{}] [thread={}] [stage=LIFECYCLE] STOPPED", context(), thread());
    }

    @Override
    public void closed(StreamOutcome outcome, long produced, long consumed) {
        Level level = outcome == StreamOutcome.FAILED ? Level.WARN : Level.INFO;
        long elapsedMs = (System.nanoTime() - startedAtNanos) / 1_000_000L;
        LOG.atLevel(level).log(
                "[{}] [thread={}] [stage=LIFECYCLE] CLOSED outcome={} produced={} consumed={} pending={} duration={}ms",
                context(), thread(), outcome, produced, consumed, produced - consumed, elapsedMs
        );
    }

    private String context() {
        return "stream=" + name + " id=" + streamId + " mode=" + mode;
    }

    private static String thread() {
        return Thread.currentThread().getName();
    }
}
