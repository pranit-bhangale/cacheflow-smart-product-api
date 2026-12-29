package com.pranit.product.sse;

import com.pranit.product.sse.api.DeliveryMode;
import com.pranit.product.sse.api.Streaming;
import com.pranit.product.sse.web.DeliveryModeResolver;
import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;

import java.lang.reflect.Method;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DeliveryModeResolverTest {

    @Streaming(value = "products", defaultMode = DeliveryMode.BUFFERED)
    void annotatedBuffered() {
    }

    @Test
    void respectsPrecedenceOrder() throws Exception {
        DeliveryModeResolver resolver = new DeliveryModeResolver(DeliveryMode.STRICT);
        Method method = DeliveryModeResolverTest.class.getDeclaredMethod("annotatedBuffered");
        Streaming annotation = method.getAnnotation(Streaming.class);

        // Global default when nothing specified
        assertThat(resolver.resolve(null, null, null)).isEqualTo(DeliveryMode.STRICT);
        // Annotation overrides global default
        assertThat(resolver.resolve(null, null, annotation)).isEqualTo(DeliveryMode.BUFFERED);
        // Query param overrides annotation
        assertThat(resolver.resolve(null, "strict", annotation)).isEqualTo(DeliveryMode.STRICT);
        // Explicit request override wins over query param and annotation
        assertThat(resolver.resolve(DeliveryMode.BUFFERED, "strict", annotation)).isEqualTo(DeliveryMode.BUFFERED);
    }

    @Test
    void rejectsInvalidQueryMode() {
        DeliveryModeResolver resolver = new DeliveryModeResolver(DeliveryMode.STRICT);
        assertThatThrownBy(() -> resolver.resolve(null, "invalid", null))
                .isInstanceOf(ResponseStatusException.class)
                .hasMessageContaining("400 BAD_REQUEST");
    }
}
