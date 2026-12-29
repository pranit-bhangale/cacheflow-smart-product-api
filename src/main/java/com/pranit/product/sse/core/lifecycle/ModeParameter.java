package com.pranit.product.sse.core.lifecycle;

import lombok.Builder;

import java.time.Duration;
import java.util.Objects;

/**
 * Runtime limits attached to a single {@link StreamingSession} based on its {@code DeliveryMode}.
 */
@Builder(toBuilder = true)
public record ModeParameter(
        int queueCapacity,
        Duration heartbeatInterval,
        Duration maxPauseDuration
) {
    public ModeParameter {
        if (queueCapacity < 1) throw new IllegalArgumentException("queueCapacity must be at least 1");
        Objects.requireNonNull(heartbeatInterval, "heartbeatInterval must not be null");
        if (!heartbeatInterval.isPositive()) throw new IllegalArgumentException("heartbeatInterval must be positive");
        Objects.requireNonNull(maxPauseDuration, "maxPauseDuration must not be null");
        if (!maxPauseDuration.isPositive()) throw new IllegalArgumentException("maxPauseDuration must be positive");
    }
}
