package com.pranit.product.sse.core.channel;

import org.jspecify.annotations.Nullable;

import java.time.Duration;

/**
 * Single-lock, type-safe handoff strategy between the producer and writer virtual threads.
 *
 * <p>Implementations encapsulate queuing, backpressure credits, and atomic stop signaling
 * so the session never suffers from split-lock races between credit acquisition and queue clears.
 *
 * @param <E> event payload type
 */
public interface DeliveryChannel<E> {

    /**
     * Maximum number of unacknowledged items allowed in flight.
     */
    int capacity();

    /**
     * Blocks until the producer is allowed to read the next item from the upstream source.
     *
     * @return {@code true} if credit was granted, {@code false} if the channel was stopped
     */
    boolean awaitCredit() throws InterruptedException;

    /**
     * Enqueues a produced item or terminal signal.
     *
     * @return {@code true} if accepted, {@code false} if the channel was already stopped
     */
    boolean publish(StreamItem<E> item) throws InterruptedException;

    /**
     * Polls the next item, waiting up to {@code timeout}.
     *
     * @return the next item, {@link StreamItem.Stop} if stopped, or {@code null} on heartbeat timeout
     */
    @Nullable StreamItem<E> poll(Duration timeout) throws InterruptedException;

    /**
     * Releases one credit after the writer has finished sending a {@link StreamItem.Data} item.
     * Must only be called after {@link #poll(Duration)} returned a {@link StreamItem.Data}.
     */
    void ack();

    /**
     * Atomically marks the channel stopped, discards buffered items, and wakes all waiting threads.
     * Idempotent and safe to call from any thread.
     */
    void stop();
}
