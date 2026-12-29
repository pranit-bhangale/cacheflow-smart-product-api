package com.pranit.product.sse.config;

import com.pranit.product.sse.api.DeliveryMode;
import lombok.Builder;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;
import java.util.Objects;

/**
 * Externalized configuration for SSE streaming with distinct settings per {@link DeliveryMode}.
 * Depends only on {@code sse.api}.
 */
@Builder(toBuilder = true)
@ConfigurationProperties("sse")
public record StreamingProperties(
        @DefaultValue("1000") int maxConnection,
        @DefaultValue("10s") Duration shutdownTimeout,
        @DefaultValue("STRICT") DeliveryMode defaultMode,
        @DefaultValue StrictConfig strict,
        @DefaultValue BufferedConfig buffered
) {
    public StreamingProperties {
        if (maxConnection < 1) {
            throw new IllegalArgumentException("sse.max-connection must be at least 1");
        }
        if (shutdownTimeout.isNegative()) {
            throw new IllegalArgumentException("sse.shutdown-timeout must not be negative");
        }
        Objects.requireNonNull(defaultMode, "sse.default-mode must not be null");
        Objects.requireNonNull(strict, "sse.strict must not be null");
        Objects.requireNonNull(buffered, "sse.buffered must not be null");
    }

    private static void validateDurations(
            String prefix,
            Duration heartbeatInterval,
            Duration maxDuration,
            Duration maxPauseDuration
    ) {
        if (!heartbeatInterval.isPositive()) {
            throw new IllegalArgumentException(prefix + ".heartbeat-interval must be positive");
        }
        if (!maxDuration.isPositive()) {
            throw new IllegalArgumentException(prefix + ".max-duration must be positive");
        }
        if (!maxPauseDuration.isPositive()) {
            throw new IllegalArgumentException(prefix + ".max-pause-duration must be positive");
        }
    }

    /**
     * Returns the immutable configuration bound to the given {@link DeliveryMode}.
     */
    public ModeSettings forMode(DeliveryMode mode) {
        Objects.requireNonNull(mode, "mode must not be null");
        return switch (mode) {
            case STRICT -> strict;
            case BUFFERED -> buffered;
        };
    }

    /**
     * Shared view over mode-specific runtime limits.
     */
    public sealed interface ModeSettings permits StrictConfig, BufferedConfig {
        int queueCapacity();

        Duration heartbeatInterval();

        Duration maxDuration();

        Duration maxPauseDuration();
    }

    /**
     * Configuration for {@link DeliveryMode#STRICT}. Capacity is always 1 (zero prefetch).
     */
    @Builder(toBuilder = true)
    public record StrictConfig(
            @DefaultValue("15s") Duration heartbeatInterval,
            @DefaultValue("30m") Duration maxDuration,
            @DefaultValue("5m") Duration maxPauseDuration
    ) implements ModeSettings {
        public StrictConfig {
            validateDurations("sse.strict", heartbeatInterval, maxDuration, maxPauseDuration);
        }

        public static StrictConfig defaults() {
            return StrictConfig.builder()
                    .heartbeatInterval(Duration.ofSeconds(15))
                    .maxDuration(Duration.ofMinutes(30))
                    .maxPauseDuration(Duration.ofMinutes(5))
                    .build();
        }

        @Override
        public int queueCapacity() {
            return 1;
        }
    }

    /**
     * Configuration for {@link DeliveryMode#BUFFERED}. Includes bounded {@code queueCapacity}.
     */
    @Builder(toBuilder = true)
    public record BufferedConfig(
            @DefaultValue("256") int queueCapacity,
            @DefaultValue("15s") Duration heartbeatInterval,
            @DefaultValue("30m") Duration maxDuration,
            @DefaultValue("5m") Duration maxPauseDuration
    ) implements ModeSettings {
        public BufferedConfig {
            if (queueCapacity < 1) {
                throw new IllegalArgumentException("sse.buffered.queue-capacity must be at least 1");
            }
            validateDurations("sse.buffered", heartbeatInterval, maxDuration, maxPauseDuration);
        }

        public static BufferedConfig defaults() {
            return BufferedConfig.builder()
                    .queueCapacity(256)
                    .heartbeatInterval(Duration.ofSeconds(15))
                    .maxDuration(Duration.ofMinutes(30))
                    .maxPauseDuration(Duration.ofMinutes(5))
                    .build();
        }
    }
}
