package com.pranit.product.sse.web;

import com.pranit.product.sse.api.DeliveryMode;
import com.pranit.product.sse.api.StreamOutcome;
import com.pranit.product.sse.api.StreamRequest;
import com.pranit.product.sse.api.Streamer;
import com.pranit.product.sse.api.StreamingState;
import com.pranit.product.sse.config.StreamingProperties;
import com.pranit.product.sse.core.lifecycle.ModeParameter;
import com.pranit.product.sse.core.lifecycle.StreamingEngine;
import com.pranit.product.sse.core.lifecycle.StreamingSession;
import com.pranit.product.sse.core.port.StreamListener;
import com.pranit.product.sse.observability.CompositeStreamListener;
import com.pranit.product.sse.observability.StreamEventLogger;
import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter.SseEventBuilder;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Thin Spring MVC facade implementing {@link Streamer} and graceful {@link SmartLifecycle}.
 * Delegates concurrency/backpressure to {@link StreamingEngine}, mode resolution to
 * {@link DeliveryModeResolver}, and tracking to {@link StreamRegistry}.
 */
@Service
public class StreamingService implements Streamer, SmartLifecycle {

    private static final Logger LOG = LoggerFactory.getLogger("sse.stream");

    private final StreamingEngine engine;
    private final DeliveryModeResolver modeResolver;
    private final StreamingMetadataResolver metadataResolver;
    private final StreamRegistry registry;
    private final StreamingProperties properties;
    private volatile boolean running;

    public StreamingService(
            StreamingEngine engine,
            DeliveryModeResolver modeResolver,
            StreamingMetadataResolver metadataResolver,
            StreamRegistry registry,
            StreamingProperties properties
    ) {
        this.engine = Objects.requireNonNull(engine, "engine must not be null");
        this.modeResolver = Objects.requireNonNull(modeResolver, "modeResolver must not be null");
        this.metadataResolver = Objects.requireNonNull(metadataResolver, "metadataResolver must not be null");
        this.registry = Objects.requireNonNull(registry, "registry must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    @Override
    public <T> ResponseEntity<SseEmitter> stream(StreamRequest<T> request) {
        Objects.requireNonNull(request, "request must not be null");
        return openStream(request, currentRequest());
    }

    private <T> ResponseEntity<SseEmitter> openStream(StreamRequest<T> request, HttpServletRequest httpRequest) {
        StreamingMetadataResolver.Metadata metadata = metadataResolver.resolve(httpRequest);
        DeliveryMode mode = modeResolver.resolve(
                request.deliveryMode(),
                httpRequest.getParameter("mode"),
                metadata.annotation()
        );
        String streamId = UUID.randomUUID().toString();
        StreamEventLogger eventLogger = new StreamEventLogger(streamId, metadata.name(), mode, metadata.logItems());
        StreamListener cleanupListener = new StreamListener() {
            @Override
            public void closed(StreamOutcome outcome, long produced, long consumed) {
                registry.remove(streamId);
            }
        };
        StreamListener listener = CompositeStreamListener.of(cleanupListener, eventLogger);

        StreamingProperties.ModeSettings modeSettings = properties.forMode(mode);
        Integer overrideCapacity = request.queueCapacity();
        if (mode == DeliveryMode.STRICT && overrideCapacity != null && overrideCapacity != 1) {
            throw new IllegalArgumentException(
                    "queueCapacity override > 1 is not allowed for STRICT mode (got " + overrideCapacity + ")"
            );
        }
        int effectiveCapacity = mode == DeliveryMode.STRICT
                ? 1
                : Objects.requireNonNullElse(overrideCapacity, modeSettings.queueCapacity());
        Duration effectiveHeartbeat = Objects.requireNonNullElse(
                request.heartbeatInterval(), modeSettings.heartbeatInterval());
        Duration effectiveMaxPause = Objects.requireNonNullElse(
                request.maxPauseDuration(), modeSettings.maxPauseDuration());
        Duration effectiveMaxDuration = Objects.requireNonNullElse(
                request.maxDuration(), modeSettings.maxDuration());

        ModeParameter sessionConfig = ModeParameter.builder()
                .queueCapacity(effectiveCapacity)
                .heartbeatInterval(effectiveHeartbeat)
                .maxPauseDuration(effectiveMaxPause)
                .build();

        SseEmitter emitter = new SseEmitter(effectiveMaxDuration.toMillis());
        StreamingSession<T, SseEventBuilder> session = engine.createSession(
                streamId, request.opener(), request.mapper(),
                Objects.requireNonNullElse(request.onCancel(), StreamRequest.NO_OP_CANCEL),
                new StreamEmitterOutput(emitter, streamId), listener, mode, sessionConfig
        ).orElseThrow(() -> {
            LOG.warn("rejected {} {}: activeStreams={}",
                    httpRequest.getMethod(), httpRequest.getRequestURI(), engine.activeStreams());
            return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Too many active streams");
        });

        registry.register(streamId, session);
        boolean started = false;
        try {
            emitter.onCompletion(session::stop);
            emitter.onError(ex -> session.stop());
            emitter.onTimeout(() -> {
                session.stop();
                StreamEmitterOutput.safeComplete(emitter);
            });
            session.start();
            started = true;
        } finally {
            if (!started) {
                registry.remove(streamId);
                session.abort();
            }
        }

        return ResponseEntity.ok()
                .contentType(MediaType.TEXT_EVENT_STREAM)
                .cacheControl(CacheControl.noCache())
                .header("X-Stream-Id", streamId)
                .header("X-Sse-Mode", mode.name())
                .header("X-Sse-Queue-Capacity", String.valueOf(session.queueCapacity()))
                .header("X-Accel-Buffering", "no")
                .body(emitter);
    }

    private static HttpServletRequest currentRequest() {
        if (RequestContextHolder.getRequestAttributes() instanceof ServletRequestAttributes attrs) {
            return attrs.getRequest();
        }
        throw new IllegalStateException("No active HTTP servlet request bound to current thread");
    }

    /**
     * Request-explicit overload useful for testing and filters without relying on {@link RequestContextHolder}.
     */
    public <T> ResponseEntity<SseEmitter> stream(DeliveryMode mode, StreamRequest<T> request, HttpServletRequest httpRequest) {
        Objects.requireNonNull(mode, "mode must not be null");
        Objects.requireNonNull(request, "request must not be null");
        Objects.requireNonNull(httpRequest, "httpRequest must not be null");
        return openStream(request.withMode(mode), httpRequest);
    }

    /**
     * Request-explicit overload using mode resolution precedence.
     */
    public <T> ResponseEntity<SseEmitter> stream(StreamRequest<T> request, HttpServletRequest httpRequest) {
        Objects.requireNonNull(request, "request must not be null");
        Objects.requireNonNull(httpRequest, "httpRequest must not be null");
        return openStream(request, httpRequest);
    }

    @Override
    public boolean pause(String streamId) {
        return registry.find(streamId).map(StreamingSession::pause).orElse(false);
    }

    @Override
    public boolean resume(String streamId) {
        return registry.find(streamId).map(StreamingSession::resume).orElse(false);
    }

    @Override
    public boolean stop(String streamId) {
        return registry.find(streamId).map(StreamingSession::stop).orElse(false);
    }

    @Override
    public Optional<StreamingState> state(String streamId) {
        return registry.find(streamId).map(StreamingSession::state);
    }

    @Override
    public int activeStreams() {
        return engine.activeStreams();
    }

    @Override
    public void start() {
        engine.open();
        running = true;
    }

    @Override
    public void stop() {
        running = false;
        engine.shutdown();
        Duration shutdownTimeout = properties.shutdownTimeout();
        try {
            if (!engine.awaitTermination(shutdownTimeout)) {
                LOG.warn("SSE graceful shutdown timed out after {} with activeStreams={}",
                        shutdownTimeout, engine.activeStreams());
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            LOG.warn("Interrupted while draining SSE streams during shutdown");
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
