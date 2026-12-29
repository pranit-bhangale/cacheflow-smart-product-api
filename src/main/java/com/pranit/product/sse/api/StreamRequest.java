package com.pranit.product.sse.api;

import io.spring.streamsource.AbstractSource;
import io.spring.streamsource.Source;
import lombok.Builder;
import org.jspecify.annotations.Nullable;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter.SseEventBuilder;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Iterator;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * Immutable, type-safe parameter object describing an SSE stream request.
 *
 * <p>Optional per-request overrides ({@code queueCapacity}, {@code heartbeatInterval},
 * {@code maxDuration}, {@code maxPauseDuration}) take precedence over the configured
 * defaults for the resolved {@link DeliveryMode}. Passing {@code queueCapacity > 1}
 * with {@link DeliveryMode#STRICT} fails fast with {@link IllegalArgumentException}.
 *
 * @param opener            lazily opens the upstream source on the producer virtual thread
 * @param mapper            converts each non-null item into an {@link SseEventBuilder}
 * @param onCancel          idempotent callback invoked at most once when stopped before completion
 * @param deliveryMode      optional explicit mode override; when {@code null}, query/annotation/default applies
 * @param queueCapacity     optional bounded buffer size override (allowed only for {@link DeliveryMode#BUFFERED})
 * @param heartbeatInterval optional per-stream heartbeat interval override
 * @param maxDuration       optional per-stream total duration override
 * @param maxPauseDuration  optional per-stream maximum paused duration override
 * @param <T>               source item type
 */
@Builder(toBuilder = true)
public record StreamRequest<T>(
        Callable<? extends Source<T>> opener,
        Function<? super T, SseEventBuilder> mapper,
        @Nullable Runnable onCancel,
        @Nullable DeliveryMode deliveryMode,
        @Nullable Integer queueCapacity,
        @Nullable Duration heartbeatInterval,
        @Nullable Duration maxDuration,
        @Nullable Duration maxPauseDuration
) {
    public static final Runnable NO_OP_CANCEL = () -> {
    };

    public StreamRequest {
        Objects.requireNonNull(opener, "opener must not be null");
        Objects.requireNonNull(mapper, "mapper must not be null");
        onCancel = onCancel != null ? onCancel : NO_OP_CANCEL;
        validateOverrides(deliveryMode, queueCapacity, heartbeatInterval, maxDuration, maxPauseDuration);
    }

    private static void validateOverrides(
            @Nullable DeliveryMode deliveryMode,
            @Nullable Integer queueCapacity,
            @Nullable Duration heartbeatInterval,
            @Nullable Duration maxDuration,
            @Nullable Duration maxPauseDuration
    ) {
        if (queueCapacity != null) {
            if (queueCapacity < 1) {
                throw new IllegalArgumentException("queueCapacity must be at least 1, got " + queueCapacity);
            }
            if (deliveryMode == DeliveryMode.STRICT && queueCapacity != 1) {
                throw new IllegalArgumentException("queueCapacity override > 1 is not allowed for STRICT mode (got " + queueCapacity + ")");
            }
        }
        if (heartbeatInterval != null && !heartbeatInterval.isPositive()) {
            throw new IllegalArgumentException("heartbeatInterval must be positive");
        }
        if (maxDuration != null && !maxDuration.isPositive()) {
            throw new IllegalArgumentException("maxDuration must be positive");
        }
        if (maxPauseDuration != null && !maxPauseDuration.isPositive()) {
            throw new IllegalArgumentException("maxPauseDuration must be positive");
        }
    }

    public static <T> StreamRequest<T> of(Callable<? extends Source<T>> opener, Function<? super T, SseEventBuilder> mapper, Runnable onCancel) {
        return StreamRequest.<T>builder()
                .opener(opener)
                .mapper(mapper)
                .onCancel(onCancel)
                .build();
    }

    public static <T> StreamRequest<T> of(DeliveryMode mode, Callable<? extends Source<T>> opener, Function<? super T, SseEventBuilder> mapper) {
        Objects.requireNonNull(mode, "mode must not be null");
        return StreamRequest.<T>builder()
                .opener(opener)
                .mapper(mapper)
                .deliveryMode(mode)
                .build();
    }

    /**
     * Creates a request that streams UTF-8 lines from an {@link InputStream}.
     * The stream is closed automatically when the session ends.
     */
    public static StreamRequest<String> lines(Callable<? extends InputStream> opener, Function<? super String, SseEventBuilder> mapper) {
        Objects.requireNonNull(opener, "opener must not be null");
        return of(() -> adaptLines(Objects.requireNonNull(opener.call(), "InputStream must not be null")), mapper);
    }

    public static <T> StreamRequest<T> of(Callable<? extends Source<T>> opener, Function<? super T, SseEventBuilder> mapper) {
        return StreamRequest.<T>builder()
                .opener(opener)
                .mapper(mapper)
                .build();
    }

    private static Source<String> adaptLines(InputStream in) {
        var reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
        return new AbstractSource<>() {

            @Override
            protected @Nullable String receiveItem() throws IOException {
                return reader.readLine();
            }

            @Override
            protected void handleClose(@Nullable Throwable failure) throws IOException {
                reader.close();
            }
        };
    }

    /**
     * Creates a request that streams non-null elements from a Java {@link Stream}.
     * The stream is closed automatically when the session ends.
     */
    public static <T> StreamRequest<T> ofStream(Callable<? extends Stream<T>> opener, Function<? super T, SseEventBuilder> mapper) {
        Objects.requireNonNull(opener, "opener must not be null");
        return of(() -> adaptStream(Objects.requireNonNull(opener.call(), "Stream must not be null")), mapper);
    }

    private static <T> Source<T> adaptStream(Stream<T> stream) {
        Iterator<T> iterator = stream.iterator();
        return new AbstractSource<>() {

            @Override
            protected @Nullable T receiveItem() {
                if (!iterator.hasNext()) return null;
                return Objects.requireNonNull(iterator.next(), "Stream element must not be null");
            }

            @Override
            protected void handleClose(@Nullable Throwable failure) {
                stream.close();
            }
        };
    }

    public StreamRequest<T> withMode(@Nullable DeliveryMode mode) {
        return toBuilder().deliveryMode(mode).build();
    }

    public StreamRequest<T> withOnCancel(Runnable cancelCallback) {
        return toBuilder().onCancel(cancelCallback).build();
    }
}
