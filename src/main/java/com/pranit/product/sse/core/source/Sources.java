package com.pranit.product.sse.core.source;

import io.spring.streamsource.AbstractSource;
import io.spring.streamsource.Source;
import org.jspecify.annotations.Nullable;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * Null-safe adapters turning common JDK sources into {@link Source} instances.
 */
public final class Sources {

    private Sources() {
        throw new UnsupportedOperationException("Utility class cannot be instantiated");
    }

    /**
     * Line-based UTF-8 upstream (HTTP response body, LLM API, process stdout).
     * Returns {@code null} cleanly at EOF as required by {@link AbstractSource}.
     */
    public static Source<String> lines(InputStream in) {
        Objects.requireNonNull(in, "InputStream must not be null");
        var reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
        return new AbstractSource<>() {

            @Override
            protected @Nullable String receiveItem() throws IOException {
                return reader.readLine();
            }

            @Override
            protected void handleClose(@Nullable Throwable failure) throws IOException {
                reader.close();
            }
        };
    }

    /**
     * Adapts a Java {@link Stream} and closes it automatically when the SSE session ends.
     * Rejects {@code null} elements rather than silently truncating the stream.
     */
    public static <T> Source<T> of(Stream<T> stream) {
        Objects.requireNonNull(stream, "Stream must not be null");
        Iterator<T> iterator = stream.iterator();
        return new AbstractSource<>() {

            @Override
            protected @Nullable T receiveItem() {
                if (!iterator.hasNext()) {
                    return null;
                }
                return Objects.requireNonNull(iterator.next(), "Stream element must not be null");
            }

            @Override
            protected void handleClose(@Nullable Throwable failure) {
                stream.close();
            }
        };
    }
}
