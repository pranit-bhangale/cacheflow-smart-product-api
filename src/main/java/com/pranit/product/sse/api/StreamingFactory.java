package com.pranit.product.sse.api;

import org.springframework.http.ResponseEntity;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.Objects;

/**
 * Minimal, segregated API for initiating Server-Sent Event (SSE) HTTP responses.
 *
 * <p>Use {@link StreamRequest} static factories ({@code of}, {@code lines}, {@code ofStream})
 * together with {@code withMode} / {@code withOnCancel} instead of combinatorial overloads.
 */
public interface StreamingFactory {

    /**
     * Opens an SSE stream with an explicit {@link DeliveryMode} attached to the session.
     */
    default <T> ResponseEntity<SseEmitter> stream(DeliveryMode mode, StreamRequest<T> request) {
        Objects.requireNonNull(mode, "mode must not be null");
        Objects.requireNonNull(request, "request must not be null");
        return stream(request.withMode(mode));
    }

    /**
     * Opens an SSE stream using the mode specified on {@code request} (or query/annotation/default fallback).
     */
    <T> ResponseEntity<SseEmitter> stream(StreamRequest<T> request);
}
