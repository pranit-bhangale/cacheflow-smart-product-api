package com.pranit.product.sse.core.channel;

import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Bounded read-ahead delivery strategy backed by a single-lock {@link ArrayDeque}.
 *
 * <p>The producer may run up to {@code capacity} unacknowledged items ahead of the writer
 * to absorb bursty upstream reads or transient network latency while keeping memory bounded.
 *
 * @param <E> event payload type
 */
public final class BufferedDeliveryChannel<E> implements DeliveryChannel<E> {

    private final int capacity;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition canProduce = lock.newCondition();
    private final Condition canConsume = lock.newCondition();
    private final Deque<StreamItem<E>> buffer;

    private int inFlight;
    private boolean stopped;

    public BufferedDeliveryChannel(int capacity) {
        if (capacity < 1) throw new IllegalArgumentException("capacity must be at least 1, got " + capacity);
        this.capacity = capacity;
        this.buffer = new ArrayDeque<>(Math.min(capacity, 64));
    }

    @Override
    public int capacity() {
        return capacity;
    }

    @Override
    public boolean awaitCredit() throws InterruptedException {
        lock.lock();
        try {
            while (!stopped && inFlight >= capacity) {
                canProduce.await();
            }
            if (stopped) {
                return false;
            }
            inFlight++;
            return true;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public boolean publish(StreamItem<E> item) throws InterruptedException {
        Objects.requireNonNull(item, "item must not be null");
        lock.lock();
        try {
            // Allow signals (Done/Failed) to enqueue even if buffer is temporarily full.
            boolean isData = item instanceof StreamItem.Data<E>;
            while (!stopped && isData && buffer.size() >= capacity) {
                canProduce.await();
            }
            if (stopped) {
                return false;
            }
            buffer.addLast(item);
            canConsume.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public @Nullable StreamItem<E> poll(Duration timeout) throws InterruptedException {
        Objects.requireNonNull(timeout, "timeout must not be null");
        long remainingNanos = timeout.toNanos();
        lock.lock();
        try {
            while (!stopped && buffer.isEmpty()) {
                if (remainingNanos <= 0) {
                    return null;
                }
                remainingNanos = canConsume.awaitNanos(remainingNanos);
            }
            if (stopped) {
                return new StreamItem.Stop<>();
            }
            StreamItem<E> item = buffer.removeFirst();
            // For non-Data signals, free the slot/credit immediately so nothing stays reserved.
            if (!(item instanceof StreamItem.Data<E>)) {
                if (inFlight > 0) {
                    inFlight--;
                }
                canProduce.signal();
            }
            return item;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void ack() {
        lock.lock();
        try {
            if (inFlight > 0) {
                inFlight--;
            }
            canProduce.signal();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void stop() {
        lock.lock();
        try {
            if (stopped) {
                return;
            }
            stopped = true;
            buffer.clear();
            inFlight = 0;
            canProduce.signalAll();
            canConsume.signalAll();
        } finally {
            lock.unlock();
        }
    }
}
