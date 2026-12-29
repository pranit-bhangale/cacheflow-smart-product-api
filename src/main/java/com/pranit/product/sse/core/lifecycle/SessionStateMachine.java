package com.pranit.product.sse.core.lifecycle;

import com.pranit.product.sse.api.StreamingState;

import java.time.Duration;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe state machine guarding all {@link StreamingState} transitions for a single session.
 * Single source of truth for READY -> RUNNING <-> PAUSED <-> RESUMED -> STOPPED -> CLOSED.
 */
final class SessionStateMachine {

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition stateChanged = lock.newCondition();
    private StreamingState state = StreamingState.READY;
    private long pausedAtNanos;

    StreamingState current() {
        lock.lock();
        try {
            return state;
        } finally {
            lock.unlock();
        }
    }

    boolean isStopped() {
        lock.lock();
        try {
            return state.isTerminal();
        } finally {
            lock.unlock();
        }
    }

    boolean isPaused() {
        lock.lock();
        try {
            return state == StreamingState.PAUSED;
        } finally {
            lock.unlock();
        }
    }

    void start() {
        lock.lock();
        try {
            if (!state.canStart()) {
                throw new IllegalStateException("Cannot start session in state " + state);
            }
            state = StreamingState.RUNNING;
        } finally {
            lock.unlock();
        }
    }

    /**
     * @return {@code true} if state transitioned from active to {@link StreamingState#PAUSED}
     */
    TransitionResult pause() {
        lock.lock();
        try {
            if (state == StreamingState.PAUSED) {
                return TransitionResult.ALREADY_IN_STATE;
            }
            if (!state.canPause()) {
                return TransitionResult.REJECTED;
            }
            state = StreamingState.PAUSED;
            pausedAtNanos = System.nanoTime();
            stateChanged.signalAll();
            return TransitionResult.CHANGED;
        } finally {
            lock.unlock();
        }
    }

    /**
     * @return {@code true} if state transitioned from {@link StreamingState#PAUSED} to {@link StreamingState#RESUMED}
     */
    TransitionResult resume() {
        lock.lock();
        try {
            if (state.isActive()) {
                return TransitionResult.ALREADY_IN_STATE;
            }
            if (!state.canResume()) {
                return TransitionResult.REJECTED;
            }
            state = StreamingState.RESUMED;
            pausedAtNanos = 0L;
            stateChanged.signalAll();
            return TransitionResult.CHANGED;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Aborts a session that was never started.
     *
     * @return {@code true} if transitioned from {@link StreamingState#READY} to {@link StreamingState#CLOSED}
     */
    boolean abortFromReady() {
        lock.lock();
        try {
            if (state == StreamingState.READY) {
                state = StreamingState.CLOSED;
                stateChanged.signalAll();
                return true;
            }
            return false;
        } finally {
            lock.unlock();
        }
    }

    StopResult requestStop() {
        lock.lock();
        try {
            if (!state.canStop()) {
                return StopResult.ALREADY_TERMINAL;
            }
            if (state == StreamingState.READY) {
                state = StreamingState.CLOSED;
                stateChanged.signalAll();
                return StopResult.CLOSED_IMMEDIATELY;
            }
            state = StreamingState.STOPPED;
            pausedAtNanos = 0L;
            stateChanged.signalAll();
            return StopResult.STOPPING;
        } finally {
            lock.unlock();
        }
    }

    boolean markStopped() {
        lock.lock();
        try {
            if (!state.isTerminal()) {
                state = StreamingState.STOPPED;
                pausedAtNanos = 0L;
                stateChanged.signalAll();
                return true;
            }
            return false;
        } finally {
            lock.unlock();
        }
    }

    void markClosed() {
        lock.lock();
        try {
            state = StreamingState.CLOSED;
            pausedAtNanos = 0L;
            stateChanged.signalAll();
        } finally {
            lock.unlock();
        }
    }

    boolean awaitProducerActive() throws InterruptedException {
        lock.lock();
        try {
            while (state == StreamingState.PAUSED) {
                stateChanged.await();
            }
            return state.isActive();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Blocks while paused up to {@code heartbeatInterval}, checking {@code maxPauseDuration}
     * under the same lock that guards {@link #state} and {@link #pausedAtNanos}.
     *
     * @return {@code ACTIVE} when ready to poll/send, {@code HEARTBEAT} when paused past interval,
     * {@code PAUSE_EXPIRED} when paused past {@code maxPauseDuration}, or {@code STOP} when terminal
     */
    WriterWaitOutcome awaitWriter(Duration heartbeatInterval, Duration maxPauseDuration) throws InterruptedException {
        long remainingNanos = heartbeatInterval.toNanos();
        long maxPauseNanos = maxPauseDuration.toNanos();
        lock.lock();
        try {
            while (state == StreamingState.PAUSED) {
                if (pausedAtNanos > 0L && (System.nanoTime() - pausedAtNanos) >= maxPauseNanos) {
                    return WriterWaitOutcome.PAUSE_EXPIRED;
                }
                if (remainingNanos <= 0) {
                    return WriterWaitOutcome.HEARTBEAT;
                }
                long timeUntilExpiry = maxPauseNanos - (System.nanoTime() - pausedAtNanos);
                long sleepNanos = Math.min(remainingNanos, Math.max(1L, timeUntilExpiry));
                long waited = sleepNanos - stateChanged.awaitNanos(sleepNanos);
                remainingNanos -= Math.max(0L, waited);
            }
            return state.isActive() ? WriterWaitOutcome.ACTIVE : WriterWaitOutcome.STOP;
        } finally {
            lock.unlock();
        }
    }

    enum TransitionResult {CHANGED, ALREADY_IN_STATE, REJECTED}

    enum StopResult {ALREADY_TERMINAL, CLOSED_IMMEDIATELY, STOPPING}

    enum WriterWaitOutcome {ACTIVE, HEARTBEAT, PAUSE_EXPIRED, STOP}
}
