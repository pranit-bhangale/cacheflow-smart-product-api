package com.pranit.product.sse.api;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a controller method to customize SSE stream logging and optional default delivery mode.
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface Streaming {

    /**
     * Name shown in stream logs and metrics tags.
     */
    String value();

    /**
     * Whether to log every produced and consumed event sequence number.
     */
    boolean items() default false;

    /**
     * Optional default delivery mode override for this endpoint when no {@code ?mode=} parameter is sent.
     */
    DeliveryMode[] defaultMode() default {};
}
