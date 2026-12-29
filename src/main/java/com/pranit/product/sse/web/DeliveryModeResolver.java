package com.pranit.product.sse.web;

import com.pranit.product.sse.api.DeliveryMode;
import com.pranit.product.sse.api.Streaming;
import org.jspecify.annotations.Nullable;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.util.Locale;
import java.util.Objects;

/**
 * Resolves the effective {@link DeliveryMode} using deterministic precedence:
 * <ol>
 *     <li>Explicit {@code StreamRequest.deliveryMode()} override</li>
 *     <li>HTTP query parameter {@code ?mode=strict|buffered}</li>
 *     <li>Endpoint {@link Streaming#defaultMode()} override</li>
 *     <li>Configured global {@code sse.default-mode}</li>
 * </ol>
 */
public final class DeliveryModeResolver {

    private final DeliveryMode globalDefault;

    public DeliveryModeResolver(DeliveryMode globalDefault) {
        this.globalDefault = Objects.requireNonNull(globalDefault, "globalDefault must not be null");
    }

    public DeliveryMode resolve(@Nullable DeliveryMode explicitOverride, @Nullable String queryParam, @Nullable Streaming annotation) {
        if (explicitOverride != null) return explicitOverride;
        if (queryParam != null && !queryParam.isBlank()) return parse(queryParam);
        if (annotation != null && annotation.defaultMode().length > 0) return annotation.defaultMode()[0];
        return globalDefault;
    }

    private static DeliveryMode parse(String raw) {
        String normalized = raw.trim().toUpperCase(Locale.ROOT);
        return switch (normalized) {
            case "STRICT" -> DeliveryMode.STRICT;
            case "BUFFERED" -> DeliveryMode.BUFFERED;
            default -> throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST, "Invalid mode '" + raw + "': must be 'buffered' or 'strict'"
            );
        };
    }
}
