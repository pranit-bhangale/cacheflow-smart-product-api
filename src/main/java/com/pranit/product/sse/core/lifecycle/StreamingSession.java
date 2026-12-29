package com.pranit.product.sse.core.lifecycle;

import com.pranit.product.sse.api.DeliveryMode;
import com.pranit.product.sse.api.StreamOutcome;
import com.pranit.product.sse.api.StreamingState;
import com.pranit.product.sse.core.channel.DeliveryChannel;
import com.pranit.product.sse.core.channel.StreamItem;
import com.pranit.product.sse.core.port.StreamListener;
import com.pranit.product.sse.core.port.StreamOutput;
import io.spring.streamsource.Source;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Coordinates the producer and writer virtual threads for a single SSE streaming session.
 *
 * <p>Lifecycle guarantees:
 * <ul>
 *     <li>{@code opener.call()} runs lazily on the producer virtual thread only after {@link #start()}.</li>
 *     <li>{@code onCancel} runs at most once when stopped before normal source completion.</li>
 *     <li>All resources, buffers, and permits are released strictly once when {@link StreamingState#CLOSED} is reached,
 *         even if user callbacks or {@code out.close()} throw {@link Throwable}.</li>
 *     <li>{@link StreamingState#CLOSED} is strictly terminal; streaming again requires a new session.</li>
 * </ul>
 *
 * @param <T> upstream source item type
 * @param <E> serialized output event type
 */
public final class StreamingSession<T, E> {

    private static final System.Logger LOG = System.getLogger(StreamingSession.class.getName());

    private final String streamId;
    private final DeliveryMode mode;
    private final DeliveryChannel<E> channel;
    private final Duration heartbeatInterval;
    private final Duration maxPauseDuration;
    private final SessionStateMachine stateMachine = new SessionStateMachine();
    private final AtomicInteger runningThreads = new AtomicInteger(2);
    private final AtomicLong produced = new AtomicLong();
    private final AtomicLong consumed = new AtomicLong();
    private final AtomicBoolean pendingPauseNotification = new AtomicBoolean();
    private final AtomicBoolean pendingResumeNotification = new AtomicBoolean();
    private final AtomicBoolean cancelInvoked = new AtomicBoolean();
    private final Callable<? extends Source<T>> opener;
    private final Function<? super T, ? extends E> mapper;
    private final Runnable onCancel;
    private final StreamOutput<E> out;
    private final StreamListener listener;
    private final Consumer<StreamingSession<T, E>> onRelease;

    private volatile @Nullable Thread producerThread;
    private volatile StreamOutcome outcome = StreamOutcome.CANCELLED;

    StreamingSession(
            String streamId,
            DeliveryMode mode,
            DeliveryChannel<E> channel,
            Duration heartbeatInterval,
            Duration maxPauseDuration,
            Callable<? extends Source<T>> opener,
            Function<? super T, ? extends E> mapper,
            Runnable onCancel,
            StreamOutput<E> out,
            StreamListener listener,
            Consumer<StreamingSession<T, E>> onRelease
    ) {
        this.streamId = streamId;
        this.mode = mode;
        this.channel = channel;
        this.heartbeatInterval = heartbeatInterval;
        this.maxPauseDuration = maxPauseDuration;
        this.opener = opener;
        this.mapper = mapper;
        this.onCancel = onCancel;
        this.out = out;
        this.listener = listener;
        this.onRelease = onRelease;
    }

    public String streamId() {
        return streamId;
    }

    public DeliveryMode mode() {
        return mode;
    }

    public int queueCapacity() {
        return channel.capacity();
    }

    public StreamingState state() {
        return stateMachine.current();
    }

    /**
     * Starts producer and writer virtual threads. Valid only from {@link StreamingState#READY}.
     */
    public void start() {
        stateMachine.start();
        safely(listener::opened);
        String shortId = streamId.length() > 8 ? streamId.substring(0, 8) : streamId;
        Thread producer = Thread.ofVirtual().name("sse-producer-" + shortId).start(this::produce);
        this.producerThread = producer;
        if (stateMachine.isStopped()) {
            // stop() raced with start() before producerThread was visible.
            producer.interrupt();
        }
        Thread.ofVirtual().name("sse-writer-" + shortId).start(this::write);
    }

    /**
     * Pauses reading and delivery without closing the source or dropping buffered items.
     */
    public boolean pause() {
        return switch (stateMachine.pause()) {
            case CHANGED -> {
                pendingResumeNotification.set(false);
                pendingPauseNotification.set(true);
                safely(listener::paused);
                yield true;
            }
            case ALREADY_IN_STATE -> true;
            case REJECTED -> false;
        };
    }

    private static void safely(Runnable call) {
        try {
            call.run();
        } catch (Throwable ex) {
            LOG.log(System.Logger.Level.WARNING, "Stream listener callback failed", ex);
        }
    }

    /**
     * Resumes a paused session from the exact remaining queued and unread items.
     */
    public boolean resume() {
        return switch (stateMachine.resume()) {
            case CHANGED -> {
                pendingPauseNotification.set(false);
                pendingResumeNotification.set(true);
                safely(listener::resumed);
                yield true;
            }
            case ALREADY_IN_STATE -> true;
            case REJECTED -> false;
        };
    }

    /**
     * Releases the session slot if {@link #start()} was never called.
     * The upstream {@code opener} is never invoked.
     */
    public void abort() {
        if (stateMachine.abortFromReady()) {
            channel.stop();
            onRelease.accept(this);
            safely(() -> listener.closed(StreamOutcome.CANCELLED, 0, 0));
        }
    }

    /**
     * Permanently stops the session. Idempotent and safe from any thread.
     * From {@link StreamingState#READY}, transitions straight to {@link StreamingState#CLOSED} without opening the source.
     */
    public boolean stop() {
        return switch (stateMachine.requestStop()) {
            case ALREADY_TERMINAL -> false;
            case CLOSED_IMMEDIATELY -> {
                channel.stop();
                onRelease.accept(this);
                safely(() -> listener.closed(StreamOutcome.CANCELLED, 0, 0));
                yield true;
            }
            case STOPPING -> {
                channel.stop();
                Thread producer = this.producerThread;
                if (producer != null && producer.isAlive()) {
                    producer.interrupt();
                }
                safely(listener::stopped);
                yield true;
            }
        };
    }

    private void produce() {
        try {
            if (stateMachine.isStopped()) {
                return;
            }
            try (Source<T> source = Objects.requireNonNull(opener.call(), "Source opener returned null")) {
                while (stateMachine.awaitProducerActive()) {
                    if (!channel.awaitCredit()) return;
                    if (!stateMachine.awaitProducerActive() || !source.receiveNext()) break;
                    T nextItem = Objects.requireNonNull(source.next(), "Source returned null item");
                    E event = Objects.requireNonNull(mapper.apply(nextItem), "Event mapper returned null");
                    if (stateMachine.isStopped()) return;
                    long seq = produced.incrementAndGet();
                    safely(() -> listener.produced(seq));
                    if (!channel.publish(new StreamItem.Data<>(event))) return;
                }
                if (!stateMachine.isStopped()) {
                    channel.publish(new StreamItem.Done<>());
                }
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            if (!stateMachine.isStopped()) publishFailureSafely();
        } catch (Throwable ex) {
            if (!stateMachine.isStopped()) {
                LOG.log(System.Logger.Level.WARNING, "SSE source failed for streamId=" + streamId, ex);
                publishFailureSafely();
            }
        } finally {
            releaseThread();
        }
    }

    private void publishFailureSafely() {
        try {
            channel.publish(new StreamItem.Failed<>());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void write() {
        boolean sourceFinished = false;
        StreamItem<E> pending = null;
        try {
            out.opened();
            while (true) {
                flushPendingStateEvents();
                switch (stateMachine.awaitWriter(heartbeatInterval, maxPauseDuration)) {
                    case STOP -> {
                        return;
                    }
                    case PAUSE_EXPIRED -> {
                        LOG.log(System.Logger.Level.INFO,
                                "Auto-stopping streamId=" + streamId + " after maxPauseDuration=" + maxPauseDuration);
                        stop();
                        return;
                    }
                    case HEARTBEAT -> {
                        out.heartbeat();
                        continue;
                    }
                    case ACTIVE -> {
                        // Proceed to poll/deliver next item.
                    }
                }
                flushPendingStateEvents();

                StreamItem<E> item;
                if (pending != null) {
                    item = pending;
                    pending = null;
                } else {
                    item = channel.poll(heartbeatInterval);
                }

                if (item == null) {
                    if (stateMachine.isStopped()) {
                        return;
                    }
                    out.heartbeat();
                    continue;
                }

                switch (item) {
                    case StreamItem.Stop<E>() -> {
                        return;
                    }
                    case StreamItem.Done<E>(), StreamItem.Failed<E>(), StreamItem.Data<E> _
                            when stateMachine.isPaused() ->
                        // Hold item/terminal signal if paused during poll so exact order is preserved on resume.
                        pending = item;
                    case StreamItem.Done<E>() -> {
                        if (stateMachine.isStopped()) {
                            return;
                        }
                        sourceFinished = true;
                        outcome = StreamOutcome.COMPLETED;
                        out.done();
                        return;
                    }
                    case StreamItem.Failed<E>() -> {
                        if (stateMachine.isStopped()) {
                            return;
                        }
                        sourceFinished = true;
                        outcome = StreamOutcome.FAILED;
                        out.failed();
                        return;
                    }
                    case StreamItem.Data<E>(var event) -> {
                        if (stateMachine.isStopped()) {
                            return;
                        }
                        out.data(event);
                        long seq = consumed.incrementAndGet();
                        safely(() -> listener.consumed(seq));
                        channel.ack();
                    }
                }
            }
        } catch (IOException | IllegalStateException disconnected) {
            LOG.log(System.Logger.Level.DEBUG, "SSE client disconnected for streamId=" + streamId, disconnected);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } catch (Throwable ex) {
            LOG.log(System.Logger.Level.WARNING, "SSE write failed for streamId=" + streamId, ex);
        } finally {
            pending = null;
            if (stateMachine.markStopped()) {
                safely(listener::stopped);
            }
            channel.stop();
            try {
                out.close();
            } catch (Throwable ex) {
                LOG.log(System.Logger.Level.DEBUG, "SSE close failed for streamId=" + streamId, ex);
            }
            if (!sourceFinished) {
                invokeOnCancelOnce();
            }
            releaseThread();
        }
    }

    private void invokeOnCancelOnce() {
        Thread producer = this.producerThread;
        if (producer != null && producer.isAlive()) {
            producer.interrupt();
        }
        if (cancelInvoked.compareAndSet(false, true)) {
            try {
                onCancel.run();
            } catch (Throwable ex) {
                LOG.log(System.Logger.Level.WARNING, "onCancel failed for streamId=" + streamId, ex);
            }
        }
    }

    private void flushPendingStateEvents() throws IOException {
        if (pendingPauseNotification.compareAndSet(true, false)) {
            out.stateChanged(StreamingState.PAUSED);
        }
        if (pendingResumeNotification.compareAndSet(true, false)) {
            out.stateChanged(StreamingState.RESUMED);
        }
    }

    private void releaseThread() {
        if (runningThreads.decrementAndGet() == 0) {
            this.producerThread = null;
            stateMachine.markClosed();
            onRelease.accept(this);
            safely(() -> listener.closed(outcome, produced.get(), consumed.get()));
        }
    }
}
