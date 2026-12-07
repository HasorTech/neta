/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.channel.SubscribeHolder;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpContent;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.LastHttpContent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("roles")
public class Http2InboundWindowAccountingTest extends Http2InboundFlowControlTestSupport {
    public Http2InboundWindowAccountingTest(boolean server) {
        super(server);
    }

    @Test
    public void paddingAndPadLengthConsumeStreamWindow() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 4, true, null);
            List<Http2Frame> frames = receiveAndOutBound(pipe, Http2Frame.data(1, Http2Flags.PADDED, new byte[] { 1, 'a', 'b', 'c', 0 }));

            try {
                assertTrue(waitUntil(() -> findFrame(frames, Http2FrameType.RST_STREAM) != null || pipe.channelOutbound().stream().anyMatch(frame -> frame instanceof Http2Frame && ((Http2Frame) frame).type() == Http2FrameType.RST_STREAM), 1000), "missing stream reset");
                frames.addAll(receiveAndOutBound(pipe));

                assertError(frames, Http2FrameType.RST_STREAM, Http2ErrorCode.FLOW_CONTROL_ERROR);
                assertEquals(1, findFrame(frames, Http2FrameType.RST_STREAM).streamId());
                assertNull(findFrame(frames, Http2FrameType.GOAWAY));
                assertFalse(pipe.channel().isClose());
            } finally {
                free(frames);
                free(drainQueue(pipe.channelInbound()));
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void paddingOnlyFramesReturnTheirEntireCredit() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 4, true, null);
            List<Http2Frame> frames = receiveAndOutBound(pipe, Http2Frame.data(1, Http2Flags.PADDED, new byte[] { 3, 0, 0, 0 }));

            try {
                assertEquals(4, credit(frames, 1));
                assertTrue(pipe.channelInbound().isEmpty());
            } finally {
                free(frames);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void connectionWindowIsSharedAcrossStreams() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 65535, true, null);
            List<HttpObject> held = new ArrayList<>();

            try {
                held.addAll(receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[16384]), Http2Frame.data(1, 0, new byte[16384])));
                held.addAll(receiveAndIntBound(pipe, Http2Frame.data(3, 0, new byte[16384])));
                pipe.channel().receiveData(Http2Frame.data(3, 0, new byte[16384]));
                assertGoAway(pipe, this.server ? 3 : 0, Http2ErrorCode.FLOW_CONTROL_ERROR, null);
            } finally {
                free(held);
                free(drainQueue(pipe.channelInbound()));
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void reducedLocalWindowTakesEffectAfterSettingsAck() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 4, false, null);
            List<HttpObject> beforeAck = receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[5]));

            try {
                assertEquals(1, beforeAck.size());

                List<Http2Frame> frames = receiveAndOutBound(pipe, Http2Frame.settingsAck(), Http2Frame.data(1, 0, new byte[1]));
                try {
                    assertError(frames, Http2FrameType.RST_STREAM, Http2ErrorCode.FLOW_CONTROL_ERROR);
                } finally {
                    free(frames);
                }
            } finally {
                free(beforeAck);
                free(drainQueue(pipe.channelInbound()));
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void largeInitialWindowDoesNotAlsoGenerateStreamWindowUpdate() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(this.server, new Http2Settings().initialWindowSize(100000))), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            try {
                free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0]), Http2Frame.settingsAck()));

                List<Http2Frame> frames = receiveAndOutBound(pipe, initialHeaders(1, new HpackEncoder(4096)));
                try {
                    assertEquals(0, credit(frames, 1));
                } finally {
                    free(frames);
                }
            } finally {
                free(drainQueue(pipe.channelInbound()));
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void negativeReceiveWindowStillAcceptsEmptyEndStream() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 4, false, null);
            List<HttpObject> received = receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[5]), Http2Frame.settingsAck(), Http2Frame.data(1, Http2Flags.END_STREAM, new byte[0]));

            try {
                assertEquals(2, received.size());
                assertInstanceOf(LastHttpContent.class, received.get(1));
                assertFalse(received.get(1).isBad());

                List<Http2Frame> frames = receiveAndOutBound(pipe);
                try {
                    assertTrue(frames.stream().noneMatch(frame -> frame.type() == Http2FrameType.RST_STREAM || frame.type() == Http2FrameType.GOAWAY));
                } finally {
                    free(frames);
                }
            } finally {
                free(received);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void discardedClosedStreamDataStillConsumesAndReturnsConnectionCredit() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 65535, true, null);
            try {
                free(receiveAndIntBound(pipe, Http2Frame.rstStream(1, new byte[4])));
                byte[] padded = new byte[16384];
                padded[0] = (byte) 255;
                List<Http2Frame> frames = receiveAndOutBound(pipe, Http2Frame.data(1, Http2Flags.PADDED, padded), Http2Frame.data(1, Http2Flags.PADDED, padded));
                try {
                    assertEquals(32768, credit(frames, 0));
                    assertEquals(0, credit(frames, 1));
                    assertTrue(pipe.channelInbound().isEmpty());
                } finally {
                    free(frames);
                }
                List<HttpObject> objects = receiveAndIntBound(pipe, Http2Frame.data(3, 0, new byte[16384]), Http2Frame.data(3, 0, new byte[16384]));
                try {
                    assertEquals(2, objects.size());
                    assertFalse(pipe.channel().isClose());
                } finally {
                    free(objects);
                }
            } finally {
                free(drainQueue(pipe.channelInbound()));
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void streamOverflowDoesNotDropFollowingStreamInSameRead() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 4, true, null);
            List<HttpObject> objects = receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[5]), Http2Frame.data(3, 0, new byte[4]));

            try {
                assertEquals(2, objects.size());
                assertEquals(1, objects.get(0).streamId());
                assertTrue(objects.get(0).isBad());
                assertEquals(3, objects.get(1).streamId());
                assertEquals(4, ((HttpContent) objects.get(1)).content().readableBytes());
                assertFalse(objects.get(1).isBad());

                List<Http2Frame> frames = receiveAndOutBound(pipe);
                try {
                    assertError(frames, Http2FrameType.RST_STREAM, Http2ErrorCode.FLOW_CONTROL_ERROR);
                } finally {
                    free(frames);
                }
            } finally {
                free(objects);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void blockedWindowUpdateDoesNotGrantUnadvertisedCredit() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicBoolean writePaused = new AtomicBoolean(false);
            VirtualPipe pipe = open(neta, 4, true, null, null, writePaused);
            List<HttpObject> objects = receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[4]));

            try {
                writePaused.set(true);
                free(receiveAndOutBound(pipe, Http2Frame.ping(0, new byte[8])));
                objects.get(0).release();
                assertTrue(receiveAndOutBound(pipe).isEmpty());
                free(receiveAndOutBound(pipe, Http2Frame.data(1, 0, new byte[1])));
                writePaused.set(false);
                assertBlockedWindowReset(pipe);
            } finally {
                free(objects);
                free(drainQueue(pipe.channelInbound()));
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void blockedWindowResetWaitsForAnActiveTransportWriter() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicBoolean writePaused = new AtomicBoolean(false);
            VirtualPipe pipe = open(neta, 4, true, null, null, writePaused);
            List<HttpObject> objects = receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[4]));
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            SubscribeHolder holder = pipe.channel().subscribe(payload -> payload.isOutbound() && payload.getData() instanceof Http2Frame && ((Http2Frame) payload.getData()).type() == Http2FrameType.PING, SubscribeMode.SYNC, payload -> {
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        failure.compareAndSet(null, new AssertionError("writer not released"));
                    }
                } catch (InterruptedException error) {
                    failure.compareAndSet(null, error);
                    Thread.currentThread().interrupt();
                }
            });
            Thread writer = new Thread(() -> {
                try {
                    writePaused.set(false);
                    pipe.channel().flush().get(5, TimeUnit.SECONDS);
                } catch (Throwable error) {
                    failure.compareAndSet(null, error);
                }
            }, "http2-window-update-writer-test");
            writer.setDaemon(true);
            ExecutorService verifier = Executors.newSingleThreadExecutor();
            Future<?> check = null;

            try {
                writePaused.set(true);
                free(receiveAndOutBound(pipe, Http2Frame.ping(0, new byte[8])));
                free(objects);
                objects.clear();
                assertTrue(receiveAndOutBound(pipe).isEmpty());
                free(receiveAndOutBound(pipe, Http2Frame.data(1, 0, new byte[1])));
                writer.start();
                assertTrue(entered.await(5, TimeUnit.SECONDS), "writer did not reach the PING");
                CountDownLatch checking = new CountDownLatch(1);
                check = verifier.submit(() -> {
                    checking.countDown();
                    assertBlockedWindowReset(pipe);
                    return null;
                });
                assertTrue(checking.await(5, TimeUnit.SECONDS));
                Future<?> pending = check;
                assertThrows(TimeoutException.class, () -> pending.get(100, TimeUnit.MILLISECONDS));
                release.countDown();
                check.get(5, TimeUnit.SECONDS);
                writer.join(5000);

                assertFalse(writer.isAlive());
                assertNull(failure.get());
            } finally {
                release.countDown();
                if (check != null && !check.isDone()) {
                    check.cancel(true);
                }
                verifier.shutdownNow();
                assertTrue(verifier.awaitTermination(5, TimeUnit.SECONDS));
                writer.join(5000);
                holder.unSubscribe();
                pipe.channel().closeNow();
                free(objects);
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }

    private void assertBlockedWindowReset(VirtualPipe pipe) throws Exception {
        // A different active transport writer can still own the queued control frames.
        pipe.channel().flush().get(5, TimeUnit.SECONDS);
        List<Http2Frame> frames = receiveAndOutBound(pipe);
        try {
            assertError(frames, Http2FrameType.RST_STREAM, Http2ErrorCode.FLOW_CONTROL_ERROR);
            assertEquals(0, credit(frames, 1));
            assertFalse(pipe.channel().isClose());
        } finally {
            free(frames);
        }
    }
}
