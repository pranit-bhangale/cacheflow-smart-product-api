package com.pranit.product.factory;

import com.pranit.product.interceptor.ApiExecutionInterceptor;
import com.pranit.product.wrapper.ApiResponse;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

@Component
@RequiredArgsConstructor
public class ApiResponseFactory {

    private final HttpServletRequest request;

    public <T> ApiResponse<T> success(final String message, final T data) {
        final Instant startTimestamp = (Instant) request.getAttribute(ApiExecutionInterceptor.START_TIMESTAMP);
        final Instant endTimestamp = Instant.now();
        return ApiResponse.<T>builder()
                .status(true)
                .message(message)
                .data(data)
                .startTimestamp(startTimestamp)
                .endTimestamp(endTimestamp)
                .latencyMs(startTimestamp != null
                        ? Duration.between(startTimestamp, endTimestamp).toMillis()
                        : 0L)
                .build();
    }
}
