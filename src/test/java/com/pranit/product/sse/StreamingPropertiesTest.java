package com.pranit.product.sse;

import com.pranit.product.sse.api.DeliveryMode;
import com.pranit.product.sse.api.StreamRequest;
import com.pranit.product.sse.config.StreamingProperties;
import com.pranit.product.sse.core.lifecycle.ModeParameter;
import com.pranit.product.sse.core.source.Sources;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Duration;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StreamingPropertiesTest {

    @Test
    void separatesStrictAndBufferedConfigWithBuilders() {
        var strict = StreamingProperties.StrictConfig.builder()
                .heartbeatInterval(Duration.ofSeconds(10))
                .maxDuration(Duration.ofMinutes(15))
                .maxPauseDuration(Duration.ofMinutes(2))
                .build();

        var buffered = StreamingProperties.BufferedConfig.builder()
                .queueCapacity(512)
                .heartbeatInterval(Duration.ofSeconds(20))
                .maxDuration(Duration.ofMinutes(45))
                .maxPauseDuration(Duration.ofMinutes(10))
                .build();

        StreamingProperties props = StreamingProperties.builder()
                .maxConnection(200)
                .shutdownTimeout(Duration.ofSeconds(5))
                .defaultMode(DeliveryMode.BUFFERED)
                .strict(strict)
                .buffered(buffered)
                .build();

        assertThat(props.forMode(DeliveryMode.STRICT).queueCapacity()).isEqualTo(1);
        assertThat(props.forMode(DeliveryMode.STRICT).heartbeatInterval()).isEqualTo(Duration.ofSeconds(10));
        assertThat(props.forMode(DeliveryMode.BUFFERED).queueCapacity()).isEqualTo(512);
        assertThat(props.forMode(DeliveryMode.BUFFERED).maxDuration()).isEqualTo(Duration.ofMinutes(45));
    }

    @Test
    void rejectsInvalidBufferedCapacityAndNegativeShutdown() {
        assertThatThrownBy(() -> StreamingProperties.BufferedConfig.builder()
                .queueCapacity(0)
                .heartbeatInterval(Duration.ofSeconds(10))
                .maxDuration(Duration.ofMinutes(10))
                .maxPauseDuration(Duration.ofMinutes(2))
                .build())
                .isInstanceOf(IllegalArgumentException.class);

        assertThatThrownBy(() -> ModeParameter.builder()
                .queueCapacity(1)
                .heartbeatInterval(Duration.ZERO)
                .maxPauseDuration(Duration.ofMinutes(1))
                .build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void streamRequestBuilderDefaultsOnCancelToNoOp() {
        StreamRequest<String> req = StreamRequest.<String>builder()
                .opener(() -> Sources.of(Stream.of("hi")))
                .mapper(s -> SseEmitter.event().data(s))
                .deliveryMode(DeliveryMode.STRICT)
                .build();

        assertThat(req.onCancel()).isSameAs(StreamRequest.NO_OP_CANCEL);
        assertThat(req.deliveryMode()).isEqualTo(DeliveryMode.STRICT);
    }

    @Test
    void streamRequestRejectsQueueCapacityAboveOneForStrictMode() {
        assertThatThrownBy(() -> StreamRequest.<String>builder()
                .opener(() -> Sources.of(Stream.of("hi")))
                .mapper(s -> SseEmitter.event().data(s))
                .deliveryMode(DeliveryMode.STRICT)
                .queueCapacity(16)
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("STRICT");
    }

    @Test
    void streamRequestAllowsCustomOverridesForBufferedMode() {
        StreamRequest<String> req = StreamRequest.<String>builder()
                .opener(() -> Sources.of(Stream.of("hi")))
                .mapper(s -> SseEmitter.event().data(s))
                .deliveryMode(DeliveryMode.BUFFERED)
                .queueCapacity(64)
                .heartbeatInterval(Duration.ofSeconds(5))
                .maxDuration(Duration.ofMinutes(10))
                .maxPauseDuration(Duration.ofMinutes(1))
                .build();

        assertThat(req.queueCapacity()).isEqualTo(64);
        assertThat(req.heartbeatInterval()).isEqualTo(Duration.ofSeconds(5));
        assertThat(req.maxDuration()).isEqualTo(Duration.ofMinutes(10));
        assertThat(req.maxPauseDuration()).isEqualTo(Duration.ofMinutes(1));
    }
}
