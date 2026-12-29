package com.pranit.product.sse;

import com.pranit.product.sse.api.DeliveryMode;
import com.pranit.product.sse.api.StreamOutcome;
import com.pranit.product.sse.api.StreamRequest;
import com.pranit.product.sse.api.StreamingState;
import com.pranit.product.sse.core.channel.BufferedDeliveryChannel;
import com.pranit.product.sse.core.channel.DeliveryChannelFactory;
import com.pranit.product.sse.core.channel.StreamItem;
import com.pranit.product.sse.core.channel.StrictDeliveryChannel;
import com.pranit.product.sse.core.lifecycle.ModeParameter;
import com.pranit.product.sse.core.lifecycle.StreamingEngine;
import com.pranit.product.sse.core.lifecycle.StreamingSession;
import com.pranit.product.sse.core.port.StreamListener;
import com.pranit.product.sse.core.port.StreamOutput;
import com.pranit.product.sse.core.source.Sources;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StreamingEngineTest {

    @Test
    void strictModeEnforcesOneInFlightLockstep() throws Exception {
        StreamingEngine engine = new StreamingEngine(2, 16, Duration.ofSeconds(5));
        List<String> trace = new CopyOnWriteArrayList<>();
        CountDownLatch closed = new CountDownLatch(1);
        AtomicReference<StreamOutcome> outcomeRef = new AtomicReference<>();

        StreamOutput<Integer> out = new RecordingOutput<>(
                event -> trace.add("C" + event),
                () -> {
                }
        );
        StreamListener listener = new StreamListener() {
            @Override
            public void produced(long seq) {
                trace.add("P" + seq);
            }

            @Override
            public void closed(StreamOutcome outcome, long produced, long consumed) {
                outcomeRef.set(outcome);
                closed.countDown();
            }
        };

        StreamingSession<Integer, Integer> session = engine.createSession(
                "strict-1",
                () -> Sources.of(Stream.of(1, 2, 3, 4)),
                i -> i,
                () -> {
                },
                out,
                listener,
                DeliveryMode.STRICT
        ).orElseThrow();

        assertThat(session.queueCapacity()).isEqualTo(1);
        session.start();

        assertThat(closed.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(outcomeRef.get()).isEqualTo(StreamOutcome.COMPLETED);
        assertThat(trace).containsExactly("P1", "C1", "P2", "C2", "P3", "C3", "P4", "C4");
        assertThat(engine.activeStreams()).isZero();
    }

    @Test
    void bufferedModeStreamsAllItemsInOrder() throws Exception {
        StreamingEngine engine = new StreamingEngine(2, 4, Duration.ofSeconds(5));
        List<Integer> received = new CopyOnWriteArrayList<>();
        CountDownLatch closed = new CountDownLatch(1);
        AtomicReference<StreamOutcome> outcomeRef = new AtomicReference<>();

        StreamingSession<Integer, Integer> session = engine.createSession(
                "buffered-1",
                () -> Sources.of(Stream.of(10, 20, 30, 40, 50)),
                i -> i,
                () -> {
                },
                new RecordingOutput<>(received::add, () -> {
                }),
                new StreamListener() {
                    @Override
                    public void closed(StreamOutcome outcome, long produced, long consumed) {
                        outcomeRef.set(outcome);
                        closed.countDown();
                    }
                },
                DeliveryMode.BUFFERED
        ).orElseThrow();

        assertThat(session.queueCapacity()).isEqualTo(4);
        session.start();

        assertThat(closed.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(outcomeRef.get()).isEqualTo(StreamOutcome.COMPLETED);
        assertThat(received).containsExactly(10, 20, 30, 40, 50);
        assertThat(engine.activeStreams()).isZero();
    }

    @Test
    void pauseAndResumePreserveExactOrderAndEmitStateEvents() throws Exception {
        StreamingEngine engine = new StreamingEngine(2, 8, Duration.ofMillis(100));
        List<Integer> received = new CopyOnWriteArrayList<>();
        List<StreamingState> states = new CopyOnWriteArrayList<>();
        CountDownLatch firstDelivered = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);

        StreamOutput<Integer> out = new StreamOutput<>() {
            @Override
            public void stateChanged(StreamingState state) {
                states.add(state);
            }

            @Override
            public void data(Integer event) {
                received.add(event);
                if (event == 1) {
                    firstDelivered.countDown();
                }
            }

            @Override
            public void heartbeat() {
            }

            @Override
            public void done() {
            }

            @Override
            public void failed() {
            }

            @Override
            public void close() {
            }
        };

        StreamingSession<Integer, Integer> session = engine.createSession(
                "pause-1",
                () -> Sources.of(Stream.of(1, 2, 3, 4)),
                i -> i,
                () -> {
                },
                out,
                new StreamListener() {
                    @Override
                    public void closed(StreamOutcome outcome, long produced, long consumed) {
                        closed.countDown();
                    }
                },
                DeliveryMode.STRICT
        ).orElseThrow();

        session.start();
        assertThat(firstDelivered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(session.pause()).isTrue();
        assertThat(session.state()).isEqualTo(StreamingState.PAUSED);

        Thread.sleep(250); // Allow heartbeats while paused.
        assertThat(session.resume()).isTrue();
        assertThat(closed.await(5, TimeUnit.SECONDS)).isTrue();

        assertThat(received).containsExactly(1, 2, 3, 4);
        assertThat(states).contains(StreamingState.PAUSED, StreamingState.RESUMED);
    }

    @Test
    void enforcesMaxCapacityAndReleasesPermitOnStop() throws Exception {
        StreamingEngine engine = new StreamingEngine(1, 4, Duration.ofSeconds(5));
        AtomicBoolean cancelled = new AtomicBoolean();
        CountDownLatch closed = new CountDownLatch(1);

        StreamingSession<String, String> first = engine.createSession(
                "cap-1",
                () -> Sources.of(Stream.generate(() -> "tick")),
                s -> s,
                () -> cancelled.set(true),
                new RecordingOutput<>(s -> {
                }, () -> {
                }),
                new StreamListener() {
                    @Override
                    public void closed(StreamOutcome outcome, long produced, long consumed) {
                        closed.countDown();
                    }
                },
                DeliveryMode.BUFFERED
        ).orElseThrow();

        Optional<StreamingSession<String, String>> rejected = engine.createSession(
                "cap-2",
                () -> Sources.of(Stream.of("x")),
                s -> s,
                () -> {
                },
                new RecordingOutput<>(s -> {
                }, () -> {
                }),
                StreamListener.NONE,
                DeliveryMode.STRICT
        );

        assertThat(rejected).isEmpty();

        first.start();
        assertThat(first.stop()).isTrue();
        assertThat(closed.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(engine.activeStreams()).isZero();
        assertThat(engine.awaitTermination(Duration.ofSeconds(2))).isTrue();
    }

    @Test
    void shutdownDrainsAllActiveSessions() throws Exception {
        StreamingEngine engine = new StreamingEngine(4, 4, Duration.ofSeconds(5));
        AtomicInteger closedCount = new AtomicInteger();

        for (int i = 0; i < 3; i++) {
            StreamingSession<String, String> session = engine.createSession(
                    "drain-" + i,
                    () -> Sources.of(Stream.generate(() -> "item")),
                    s -> s,
                    () -> {
                    },
                    new RecordingOutput<>(s -> {
                    }, () -> {
                    }),
                    new StreamListener() {
                        @Override
                        public void closed(StreamOutcome outcome, long produced, long consumed) {
                            closedCount.incrementAndGet();
                        }
                    },
                    DeliveryMode.STRICT
            ).orElseThrow();
            session.start();
        }

        engine.shutdown();
        assertThat(engine.awaitTermination(Duration.ofSeconds(5))).isTrue();
        assertThat(closedCount.get()).isEqualTo(3);
        assertThat(engine.activeStreams()).isZero();
    }

    @Test
    void channelsStopAtomicallyAndReturnStopSignal() throws Exception {
        StrictDeliveryChannel<String> strict = new StrictDeliveryChannel<>();
        strict.stop();
        assertThat(strict.awaitCredit()).isFalse();
        assertThat(strict.publish(new StreamItem.Data<>("a"))).isFalse();
        assertThat(strict.poll(Duration.ofMillis(50))).isInstanceOf(StreamItem.Stop.class);

        BufferedDeliveryChannel<String> buffered = new BufferedDeliveryChannel<>(2);
        assertThat(buffered.awaitCredit()).isTrue();
        assertThat(buffered.publish(new StreamItem.Data<>("a"))).isTrue();
        buffered.stop();
        assertThat(buffered.awaitCredit()).isFalse();
        assertThat(buffered.poll(Duration.ofMillis(50))).isInstanceOf(StreamItem.Stop.class);
    }

    @Test
    void sourcesLinesHandlesEofAndRejectsNullStreamElement() throws Exception {
        try (var lines = Sources.lines(new ByteArrayInputStream("one\ntwo\n".getBytes(StandardCharsets.UTF_8)))) {
            assertThat(lines.receiveNext()).isTrue();
            assertThat(lines.next()).isEqualTo("one");
            assertThat(lines.receiveNext()).isTrue();
            assertThat(lines.next()).isEqualTo("two");
            assertThat(lines.receiveNext()).isFalse();
        }

        try (var withNull = Sources.of(Stream.of("ok", null))) {
            assertThat(withNull.receiveNext()).isTrue();
            assertThat(withNull.next()).isEqualTo("ok");
            assertThatThrownBy(withNull::receiveNext)
                    .isInstanceOf(NullPointerException.class);
        }
    }

    @Test
    void abandonedPausedSessionAutoStopsAfterMaxPauseDuration() throws Exception {
        StreamingEngine engine = new StreamingEngine(
                1,
                4,
                Duration.ofMillis(50),
                Duration.ofMillis(150),
                new DeliveryChannelFactory()
        );
        CountDownLatch firstDelivered = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        AtomicReference<StreamOutcome> outcomeRef = new AtomicReference<>();

        StreamingSession<Integer, Integer> session = engine.createSession(
                "paused-timeout",
                () -> Sources.of(Stream.of(1, 2, 3)),
                i -> i,
                () -> {
                },
                new RecordingOutput<>(i -> {
                    if (i == 1) {
                        firstDelivered.countDown();
                    }
                }, () -> {
                }),
                new StreamListener() {
                    @Override
                    public void closed(StreamOutcome outcome, long produced, long consumed) {
                        outcomeRef.set(outcome);
                        closed.countDown();
                    }
                },
                DeliveryMode.STRICT
        ).orElseThrow();

        session.start();
        assertThat(firstDelivered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(session.pause()).isTrue();

        assertThat(closed.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(outcomeRef.get()).isEqualTo(StreamOutcome.CANCELLED);
        assertThat(session.state()).isEqualTo(StreamingState.CLOSED);
        assertThat(engine.activeStreams()).isZero();
    }

    @Test
    void streamRequestFactoriesAttachModeAndAdaptSources() throws Exception {
        StreamRequest<String> linesReq = StreamRequest.lines(
                () -> new ByteArrayInputStream("a\nb\n".getBytes(StandardCharsets.UTF_8)),
                line -> SseEmitter.event().data(line)
        ).withMode(DeliveryMode.BUFFERED);

        assertThat(linesReq.deliveryMode()).isEqualTo(DeliveryMode.BUFFERED);
        try (var source = linesReq.opener().call()) {
            assertThat(source.receiveNext()).isTrue();
            assertThat(source.next()).isEqualTo("a");
            assertThat(source.receiveNext()).isTrue();
            assertThat(source.next()).isEqualTo("b");
            assertThat(source.receiveNext()).isFalse();
        }

        StreamRequest<Integer> streamReq = StreamRequest.ofStream(
                () -> Stream.of(1, 2),
                n -> SseEmitter.event().data(n)
        ).withMode(DeliveryMode.STRICT);

        assertThat(streamReq.deliveryMode()).isEqualTo(DeliveryMode.STRICT);
        try (var source = streamReq.opener().call()) {
            assertThat(source.receiveNext()).isTrue();
            assertThat(source.next()).isEqualTo(1);
            assertThat(source.receiveNext()).isTrue();
            assertThat(source.next()).isEqualTo(2);
            assertThat(source.receiveNext()).isFalse();
        }
    }

    @Test
    void readyStopAndAbortNeverOpenUpstreamSource() {
        StreamingEngine engine = new StreamingEngine(1, 4, Duration.ofSeconds(5));
        AtomicBoolean opened = new AtomicBoolean();

        StreamingSession<String, String> stopped = engine.createSession(
                "lazy-stop",
                () -> {
                    opened.set(true);
                    return Sources.of(Stream.of("x"));
                },
                s -> s,
                () -> {
                },
                new RecordingOutput<>(s -> {
                }, () -> {
                }),
                StreamListener.NONE,
                DeliveryMode.STRICT
        ).orElseThrow();

        assertThat(stopped.state()).isEqualTo(StreamingState.READY);
        assertThat(stopped.pause()).isFalse();
        assertThat(stopped.resume()).isFalse();
        assertThat(stopped.stop()).isTrue();
        assertThat(stopped.state()).isEqualTo(StreamingState.CLOSED);
        assertThat(opened.get()).isFalse();
        assertThat(engine.activeStreams()).isZero();
        assertThatThrownBy(stopped::start).isInstanceOf(IllegalStateException.class);
        assertThat(stopped.pause()).isFalse();
        assertThat(stopped.resume()).isFalse();
        assertThat(stopped.stop()).isFalse();
    }

    @Test
    void directStopFromPausedRunsOnCancelOnceAndReleasesPermit() throws Exception {
        StreamingEngine engine = new StreamingEngine(1, 4, Duration.ofSeconds(5));
        AtomicInteger cancelCount = new AtomicInteger();
        CountDownLatch firstDelivered = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        AtomicReference<StreamOutcome> outcomeRef = new AtomicReference<>();

        StreamingSession<Integer, Integer> session = engine.createSession(
                "pause-stop",
                () -> Sources.of(Stream.of(1, 2, 3, 4)),
                i -> i,
                cancelCount::incrementAndGet,
                new RecordingOutput<>(i -> {
                    if (i == 1) {
                        firstDelivered.countDown();
                    }
                }, () -> {
                    throw new IllegalStateException("close failure must not leak permit");
                }),
                new StreamListener() {
                    @Override
                    public void closed(StreamOutcome outcome, long produced, long consumed) {
                        outcomeRef.set(outcome);
                        closed.countDown();
                    }
                },
                DeliveryMode.STRICT
        ).orElseThrow();

        session.start();
        assertThat(firstDelivered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(session.pause()).isTrue();
        assertThat(session.state()).isEqualTo(StreamingState.PAUSED);

        assertThat(session.stop()).isTrue();
        assertThat(session.stop()).isFalse();
        assertThat(closed.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(outcomeRef.get()).isEqualTo(StreamOutcome.CANCELLED);
        assertThat(session.state()).isEqualTo(StreamingState.CLOSED);
        assertThat(cancelCount.get()).isEqualTo(1);
        assertThat(engine.activeStreams()).isZero();
    }

    @Test
    void strictModeRejectsQueueCapacityGreaterThanOneInEngine() {
        StreamingEngine engine = new StreamingEngine(2, 16, Duration.ofSeconds(5));
        ModeParameter badConfig = ModeParameter.builder()
                .queueCapacity(8)
                .heartbeatInterval(Duration.ofSeconds(5))
                .maxPauseDuration(Duration.ofMinutes(1))
                .build();

        assertThatThrownBy(() -> engine.createSession(
                "bad-strict",
                () -> Sources.of(Stream.of("a")),
                s -> s,
                () -> {
                },
                new RecordingOutput<>(s -> {
                }, () -> {
                }),
                StreamListener.NONE,
                DeliveryMode.STRICT,
                badConfig
        )).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("queueCapacity == 1");
        assertThat(engine.activeStreams()).isZero();
    }

    private record RecordingOutput<E>(
            java.util.function.Consumer<E> onData,
            Runnable onClose
    ) implements StreamOutput<E> {

        @Override
        public void data(E event) throws IOException {
            onData.accept(event);
        }

        @Override
        public void heartbeat() {
        }

        @Override
        public void done() {
        }

        @Override
        public void failed() {
        }

        @Override
        public void close() {
            onClose.run();
        }
    }
}
