package com.pranit.product.sse.web;

import com.pranit.product.sse.api.StreamingState;
import com.pranit.product.sse.core.port.StreamOutput;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter.SseEventBuilder;

import java.io.IOException;
import java.util.Objects;

/**
 * Spring MVC {@link SseEmitter} adapter implementing {@link StreamOutput}.
 * Uses typed DTO serialization instead of manual JSON string concatenation.
 */
final class StreamEmitterOutput implements StreamOutput<SseEventBuilder> {

    private static final String EVENT_STATE = "stream-state";
    private static final String EVENT_DONE = "done";
    private static final String EVENT_ERROR = "stream-error";
    private static final String HEARTBEAT_COMMENT = "hb";

    private final SseEmitter emitter;
    private final String streamId;

    StreamEmitterOutput(SseEmitter emitter, String streamId) {
        this.emitter = Objects.requireNonNull(emitter, "emitter must not be null");
        this.streamId = Objects.requireNonNull(streamId, "streamId must not be null");
    }

    @Override
    public void opened() throws IOException {
        stateChanged(StreamingState.RUNNING);
    }

    @Override
    public void stateChanged(StreamingState state) throws IOException {
        emitter.send(SseEmitter.event().name(EVENT_STATE).data(new StreamStateEvent(streamId, state), MediaType.APPLICATION_JSON));
    }

    @Override
    public void data(SseEventBuilder event) throws IOException {
        emitter.send(event);
    }

    @Override
    public void heartbeat() throws IOException {
        emitter.send(SseEmitter.event().comment(HEARTBEAT_COMMENT));
    }

    @Override
    public void done() throws IOException {
        emitter.send(SseEmitter.event().name(EVENT_DONE).data(""));
    }

    @Override
    public void failed() throws IOException {
        // Never leak internal exception details to the client.
        emitter.send(SseEmitter.event().name(EVENT_ERROR).data("stream failed"));
    }

    @Override
    public void close() {
        safeComplete(emitter);
    }

    static void safeComplete(SseEmitter emitter) {
        try {
            emitter.complete();
        } catch (IllegalStateException ignored) {
            // Already completed by the servlet container.
        }
    }

    record StreamStateEvent(String streamId, StreamingState state) {
    }
}
