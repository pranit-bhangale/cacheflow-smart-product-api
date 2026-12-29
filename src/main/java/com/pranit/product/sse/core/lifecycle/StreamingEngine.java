package com.pranit.product.sse.core.lifecycle;

import com.pranit.product.sse.api.DeliveryMode;
import com.pranit.product.sse.core.channel.DeliveryChannel;
import com.pranit.product.sse.core.channel.DeliveryChannelFactory;
import com.pranit.product.sse.core.port.StreamListener;
import com.pranit.product.sse.core.port.StreamOutput;
import io.spring.streamsource.Source;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.function.Function;

/**
 * Framework-free core streaming engine.
 * Each created session receives the {@link ModeParameter} corresponding to its attached {@link DeliveryMode}
 * (or an explicit per-session override).
 */
public final class StreamingEngine {

    private final StreamAdmissionControl admission;
    private final DeliveryChannelFactory channelFactory;
    private final Function<DeliveryMode, ModeParameter> modeResolver;

    public StreamingEngine(int maxStreams, int bufferedQueueCapacity, Duration heartbeatInterval) {
        this(
                maxStreams,
                bufferedQueueCapacity,
                heartbeatInterval,
                Duration.ofMinutes(5),
                new DeliveryChannelFactory()
        );
    }

    public StreamingEngine(
            int maxStreams, int bufferedQueueCapacity,
            Duration heartbeatInterval, Duration maxPauseDuration,
            DeliveryChannelFactory channelFactory
    ) {
        this(maxStreams, mode -> ModeParameter.builder()
                .queueCapacity(mode == DeliveryMode.STRICT ? 1 : bufferedQueueCapacity)
                .heartbeatInterval(heartbeatInterval)
                .maxPauseDuration(maxPauseDuration)
                .build(), channelFactory
        );
    }

    public StreamingEngine(
            int maxStreams,
            Function<DeliveryMode, ModeParameter> modeResolver,
            DeliveryChannelFactory channelFactory
    ) {
        this.admission = new StreamAdmissionControl(maxStreams);
        this.modeResolver = Objects.requireNonNull(modeResolver, "modeConfigResolver must not be null");
        this.channelFactory = Objects.requireNonNull(channelFactory, "channelFactory must not be null");
    }

    /**
     * Creates a new session using the default {@link ModeParameter} for {@code mode}.
     * Returns {@link Optional#empty()} instead of {@code null} when rejected.
     */
    public <T, E> Optional<StreamingSession<T, E>> createSession(
            String streamId, Callable<? extends Source<T>> opener,
            Function<? super T, ? extends E> mapper, Runnable onCancel,
            StreamOutput<E> out, StreamListener listener, DeliveryMode mode
    ) {
        Objects.requireNonNull(mode, "mode must not be null");
        ModeParameter config = Objects.requireNonNull(modeResolver.apply(mode), "modeConfig must not be null");
        return createSession(streamId, opener, mapper, onCancel, out, listener, mode, config);
    }

    /**
     * Creates a new session with an explicit per-session {@link ModeParameter}.
     * Zero buffers or threads are allocated if admission is rejected.
     */
    public <T, E> Optional<StreamingSession<T, E>> createSession(
            String streamId, Callable<? extends Source<T>> opener,
            Function<? super T, ? extends E> mapper, Runnable onCancel,
            StreamOutput<E> out, StreamListener listener, DeliveryMode mode,
            ModeParameter modeParameter
    ) {
        Objects.requireNonNull(streamId, "streamId must not be null");
        Objects.requireNonNull(opener, "opener must not be null");
        Objects.requireNonNull(mapper, "mapper must not be null");
        Objects.requireNonNull(onCancel, "onCancel must not be null");
        Objects.requireNonNull(out, "out must not be null");
        Objects.requireNonNull(listener, "listener must not be null");
        Objects.requireNonNull(mode, "mode must not be null");
        Objects.requireNonNull(modeParameter, "modeParameter must not be null");

        if (mode == DeliveryMode.STRICT && modeParameter.queueCapacity() != 1) {
            throw new IllegalArgumentException(
                    "STRICT mode requires queueCapacity == 1, got " + modeParameter.queueCapacity()
            );
        }

        if (!admission.tryAcquire()) return Optional.empty();

        DeliveryChannel<E> channel = channelFactory.create(mode, modeParameter.queueCapacity());
        StreamingSession<T, E> session = new StreamingSession<>(
                streamId, mode, channel, modeParameter.heartbeatInterval(),
                modeParameter.maxPauseDuration(), opener, mapper, onCancel,
                out, listener, admission::release
        );

        if (!admission.register(session)) return Optional.empty();

        return Optional.of(session);
    }

    public int activeStreams() {
        return admission.activeCount();
    }

    public void open() {
        admission.open();
    }

    public void shutdown() {
        admission.shutdown();
    }

    public boolean awaitTermination(Duration timeout) throws InterruptedException {
        return admission.awaitTermination(timeout);
    }
}
