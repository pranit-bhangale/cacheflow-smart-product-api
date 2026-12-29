package com.pranit.product.sse.core.channel;

import java.util.Objects;

/**
 * Type-safe algebraic message passed between the producer and writer virtual threads.
 * Replaces untyped {@code Object} queues and unchecked casts.
 *
 * @param <E> event payload type
 */
public sealed interface StreamItem<E>
        permits StreamItem.Data, StreamItem.Done, StreamItem.Failed, StreamItem.Stop {

    record Data<E>(E event) implements StreamItem<E> {
        public Data {
            Objects.requireNonNull(event, "event must not be null");
        }
    }

    record Done<E>() implements StreamItem<E> {
    }

    record Failed<E>() implements StreamItem<E> {
    }

    record Stop<E>() implements StreamItem<E> {
    }
}
