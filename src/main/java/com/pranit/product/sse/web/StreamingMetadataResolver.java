package com.pranit.product.sse.web;

import com.pranit.product.sse.api.Streaming;
import jakarta.servlet.http.HttpServletRequest;
import org.jspecify.annotations.Nullable;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerMapping;

/**
 * Extracts {@link Streaming} metadata from the matched Spring MVC {@link HandlerMethod}.
 */
public final class StreamingMetadataResolver {

    public record Metadata(String name, boolean logItems, @Nullable Streaming annotation) {
    }

    public Metadata resolve(HttpServletRequest request) {
        Streaming annotation = request.getAttribute(HandlerMapping.BEST_MATCHING_HANDLER_ATTRIBUTE)
                instanceof HandlerMethod handler
                ? handler.getMethodAnnotation(Streaming.class)
                : null;
        String name = annotation != null
                ? annotation.value()
                : request.getMethod() + " " + request.getRequestURI();
        boolean logItems = annotation != null && annotation.items();
        return new Metadata(name, logItems, annotation);
    }
}
