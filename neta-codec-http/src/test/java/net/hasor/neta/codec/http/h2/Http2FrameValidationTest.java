/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.SubscribeHolder;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.DefaultFullHttpRequest;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2FrameValidationTest extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { true }, new Object[] { false });
    }

    private final boolean server;

    public Http2FrameValidationTest(boolean server) {
        this.server = server;
    }

    @Test
    public void pingAndGoawayRequireStreamZero() throws Throwable {
        autoCloseNeta(neta -> {
            for (int type : new int[] { Http2FrameType.PING, Http2FrameType.GOAWAY }) {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                try {
                    receiveAndIntBound(pipe, new Http2Frame(type, 0, 1, new byte[8]));
                    assertGoAway(pipe, 0, Http2ErrorCode.PROTOCOL_ERROR, null);
                } finally {
                    pipe.channel().closeNow();
                }
            }
        });
    }

    @Test
    public void pingAndPingAckRequireExactlyEightBytes() throws Throwable {
        autoCloseNeta(neta -> {
            for (int flags : new int[] { Http2Flags.NONE, Http2Flags.ACK }) {
                for (int length : new int[] { 0, 7, 9 }) {
                    VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                    try {
                        List<HttpObject> received = receiveAndIntBound(pipe, Http2Frame.ping(flags, new byte[length]));
                        try {
                            assertTrue(received.isEmpty());
                            assertGoAway(pipe, 0, Http2ErrorCode.FRAME_SIZE_ERROR, "PING");
                            assertNull(findEvent(pipe.channelEvents(), Http2PongEvent.class));
                        } finally {
                            free(received);
                        }
                    } finally {
                        pipe.channel().closeNow();
                        free(drainQueue(pipe.channelInbound()));
                        free(drainQueue(pipe.channelOutbound()));
                    }
                }
            }
        });
    }

    @Test
    public void unknownFrameOutsideAFieldBlockDoesNotInterruptTheConnection() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            byte[] ping = { 1, 2, 3, 4, 5, 6, 7, 8 };
            try {
                free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
                List<Http2Frame> outbound = receiveAndOutBound(pipe, new Http2Frame(0xfe, 0x82, 3, new byte[] { 1 }), Http2Frame.ping(0, ping));
                try {
                    assertEquals(1, outbound.size());
                    Http2Frame acknowledgement = outbound.get(0);
                    assertEquals(Http2FrameType.PING, acknowledgement.type());
                    assertEquals(Http2Flags.ACK, acknowledgement.flags());
                    assertArrayEquals(ping, acknowledgement.payload());
                    assertFalse(pipe.channel().isClose());
                    assertTrue(pipe.channelInboundErrors().isEmpty());
                } finally {
                    free(outbound);
                }
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void priorityOnStreamZeroIsAConnectionError() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            try {
                receiveAndIntBound(pipe, Http2Frame.priority(0, new byte[] { 0, 0, 0, 1, 0 }));
                assertGoAway(pipe, 0, Http2ErrorCode.PROTOCOL_ERROR, null);
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void streamFramesCannotUseTheConnectionIdentifier() throws Throwable {
        autoCloseNeta(neta -> {
            for (Http2Frame frame : new Http2Frame[] { Http2Frame.data(0, 0, new byte[0]), Http2Frame.data(0, 1, new byte[] { 1 }), Http2Frame.headers(0, 4, new byte[0]), Http2Frame.rstStream(0, new byte[4]), Http2Frame.pushPromise(0, 4, new byte[] { 0, 0, 0, 2 }), Http2Frame.continuation(0, 4, new byte[0]) }) {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                try {
                    List<HttpObject> objects = receiveAndIntBound(pipe, frame);
                    try {
                        assertTrue(objects.isEmpty());
                        assertGoAway(pipe, 0, Http2ErrorCode.PROTOCOL_ERROR, null);
                    } finally {
                        free(objects);
                    }
                } finally {
                    pipe.channel().closeNow();
                    free(drainQueue(pipe.channelInbound()));
                    free(drainQueue(pipe.channelOutbound()));
                }
            }
        });
    }

    @Test
    public void malformedPriorityResetsOnlyItsStreamAndProcessesTheFollowingPing() throws Throwable {
        autoCloseNeta(neta -> {
            for (int size : new int[] { 0, 1, 2, 3, 4, 6, 8 }) {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                try {
                    if (this.server) {
                        prepareHttp2ResponseEncoder(pipe, 1);
                    } else {
                        prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                    }
                    byte[] payload = { 0, 1, 2, 3, 4, 5, 6, (byte) 0xff };
                    free(receiveAndIntBound(pipe, Http2Frame.priority(1, new byte[size]), Http2Frame.ping(0, payload)));
                    assertPriorityResetAndPing(pipe, size, payload);
                } finally {
                    pipe.channel().closeNow();
                }
            }
        });
    }

    @Test
    public void malformedPriorityDoesNotResetAnAlreadyClosedStream() throws Throwable {
        autoCloseNeta(neta -> {
            for (boolean peerReset : new boolean[] { false, true }) {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                try {
                    if (this.server) {
                        prepareHttp2ResponseEncoder(pipe, 1);
                    } else {
                        prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                    }

                    Http2Frame close = peerReset ? Http2Frame.rstStream(1, new byte[] { 0, 0, 0, 8 }) : Http2Frame.priority(1, new byte[4]);
                    byte[] pingPayload = { 1, 2, 3, 4, 5, 6, 7, 8 };
                    free(receiveAndIntBound(pipe, close, Http2Frame.priority(1, new byte[3]), priorityFrame(1, 1, 16, false), priorityFrame(1, 0, 16, false), Http2Frame.ping(0, pingPayload)));
                    pipe.channel().flush().get(5, TimeUnit.SECONDS);

                    List<Http2Frame> frames = drainQueue(pipe.channelOutbound());
                    try {
                        assertEquals(peerReset ? 0 : 1, frames.stream().filter(frame -> frame.type() == Http2FrameType.RST_STREAM).count());
                        if (!peerReset) {
                            Http2Frame reset = findFrame(frames, Http2FrameType.RST_STREAM);
                            assertEquals(1, reset.streamId());
                            assertEquals(Http2ErrorCode.FRAME_SIZE_ERROR, readHttp2UnsignedInt(reset.payload(), reset.payloadOffset()));
                        }

                        Http2Frame pong = findFrame(frames, Http2FrameType.PING);
                        assertNotNull(pong);
                        assertTrue(Http2Flags.ack(pong.flags()));
                        assertArrayEquals(pingPayload, Arrays.copyOfRange(pong.payload(), pong.payloadOffset(), pong.payloadOffset() + pong.payloadLength()));
                        assertNotNull(findEvent(pipe.channelEvents(), Http2PriorityEvent.class), "valid PRIORITY remains permitted on a closed stream");
                        assertNull(findFrame(frames, Http2FrameType.GOAWAY));
                        assertFalse(pipe.channel().isClose());
                    } finally {
                        free(frames);
                    }
                } finally {
                    pipe.channel().closeNow();
                    free(drainQueue(pipe.channelInbound()));
                    free(drainQueue(pipe.channelOutbound()));
                }
            }
        });
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetAndFollowingPingWaitForTheActiveVirtualWriter() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> ctx.addLast("message", new Http2ObjectDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            SubscribeHolder holder = pipe.channel().subscribe(payload -> payload.isOutbound() && payload.getData() instanceof Http2Frame && ((Http2Frame) payload.getData()).type() == Http2FrameType.RST_STREAM, SubscribeMode.SYNC, payload -> {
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
                    free(receiveAndIntBound(pipe, Http2Frame.priority(1, new byte[4])));
                } catch (Throwable error) {
                    failure.compareAndSet(null, error);
                }
            }, "http2-priority-writer-test");
            writer.setDaemon(true);
            ExecutorService verifier = Executors.newSingleThreadExecutor();
            Future<?> check = null;

            try {
                if (this.server) {
                    prepareHttp2ResponseEncoder(pipe, 1);
                } else {
                    prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                }
                writer.start();
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                byte[] payload = { (byte) 0xff, 6, 5, 4, 3, 2, 1, 0 };
                free(receiveAndIntBound(pipe, Http2Frame.ping(0, payload)));

                assertTrue(pipe.channelOutbound().stream().anyMatch(value -> value instanceof Http2Frame && ((Http2Frame) value).type() == Http2FrameType.RST_STREAM));
                assertFalse(pipe.channelOutbound().stream().anyMatch(value -> value instanceof Http2Frame && ((Http2Frame) value).type() == Http2FrameType.PING));

                CountDownLatch checking = new CountDownLatch(1);
                check = verifier.submit(() -> {
                    checking.countDown();
                    assertPriorityResetAndPing(pipe, 4, payload);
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
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }

    private void assertPriorityResetAndPing(VirtualPipe pipe, int size, byte[] payload) throws Exception {
        // RCV completion does not wait for another active transport writer.
        pipe.channel().flush().get(5, TimeUnit.SECONDS);
        List<Http2Frame> frames = drainQueue(pipe.channelOutbound());
        try {
            Http2Frame reset = findFrame(frames, Http2FrameType.RST_STREAM);
            assertNotNull(reset, "length=" + size);
            assertEquals(1, reset.streamId());
            assertEquals(Http2ErrorCode.FRAME_SIZE_ERROR, readHttp2UnsignedInt(reset.payload(), reset.payloadOffset()));
            Http2Frame ping = findFrame(frames, Http2FrameType.PING);
            assertNotNull(ping, "missing PING ACK: length=" + size);
            assertTrue(Http2Flags.ack(ping.flags()));
            assertEquals(0, ping.streamId());
            assertArrayEquals(payload, Arrays.copyOfRange(ping.payload(), ping.payloadOffset(), ping.payloadOffset() + ping.payloadLength()));
            assertEquals(1, frames.stream().filter(frame -> frame.type() == Http2FrameType.RST_STREAM).count());
            assertEquals(1, frames.stream().filter(frame -> frame.type() == Http2FrameType.PING).count());
            assertFalse(pipe.channel().isClose());
            assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
            assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
        } finally {
            free(frames);
        }
    }

    @Test
    public void validIdlePrioritiesDoNotConsumeRequestIds() throws Throwable {
        autoCloseNeta(neta -> {
            for (int slots : new int[] { 1, 16 }) {
                ProtoConfig config = new ProtoConfig();
                config.setRcvSlotSize(slots);
                config.setSndSlotSize(slots);
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", config, new Http2ObjectDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                try {
                    free(receiveAndIntBound(pipe, priorityFrame(101, 100, 256, true)));
                    free(receiveAndIntBound(pipe, priorityFrame(100, 0, 1, false)));

                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                    assertNotNull(findEvent(pipe.channelEvents(), Http2PriorityEvent.class));
                    for (int stream : new int[] { 1, 101 }) {
                        if (this.server) {
                            prepareHttp2ResponseEncoder(pipe, stream);
                        } else {
                            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/");
                            request.scheme("https");
                            request.addHeader("host", "example.test");
                            List<Http2Frame> sent = sendAndOutBound(pipe, request.streamId(stream));
                            try {
                                Http2Frame headers = findFrame(sent, Http2FrameType.HEADERS);
                                assertNotNull(headers);
                                assertEquals(stream, headers.streamId());
                            } finally {
                                free(sent);
                            }
                        }
                    }

                    assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                    assertNull(findEvent(pipe.channelEvents(), Http2GoawayEvent.class));
                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                    assertFalse(pipe.channel().isClose());
                } finally {
                    pipe.channel().closeNow();
                    free(drainQueue(pipe.channelInbound()));
                    free(drainQueue(pipe.channelOutbound()));
                }
            }
        });
    }

    @Test
    public void invalidIdlePriorityClosesWithoutSendingAnIdleReset() throws Throwable {
        autoCloseNeta(neta -> {
            for (int slots : new int[] { 1, 16 }) {
                for (int stream : new int[] { 1, 2, 101, 102 }) {
                    for (int size : new int[] { 0, 1, 4, 5, 6, 8 }) {
                        ProtoConfig config = new ProtoConfig();
                        config.setRcvSlotSize(slots);
                        config.setSndSlotSize(slots);
                        VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", config, new Http2ObjectDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                        try {
                            byte[] payload = new byte[size + 7];
                            Arrays.fill(payload, (byte) 0x7f);
                            Arrays.fill(payload, 3, size + 3, (byte) 0);
                            if (size == 5) {
                                java.nio.ByteBuffer.wrap(payload, 3, 4).putInt(stream);
                            }
                            free(receiveAndIntBound(pipe, new Http2Frame(Http2FrameType.PRIORITY, 0xff, stream, payload, 3, size)));

                            assertFalse(pipe.channelOutbound().stream().anyMatch(item -> item instanceof Http2Frame && ((Http2Frame) item).type() == Http2FrameType.RST_STREAM), "idle stream cannot be reset");
                            assertTrue(waitUntil(() -> pipe.channel().isClose() && pipe.channelOutbound().stream().anyMatch(item -> item instanceof Http2Frame && ((Http2Frame) item).type() == Http2FrameType.GOAWAY), 1000), "missing GOAWAY: slots=" + slots + ",stream=" + stream + ",length=" + size);
                            assertFalse(pipe.channelOutbound().stream().anyMatch(item -> item instanceof Http2Frame && ((Http2Frame) item).type() == Http2FrameType.RST_STREAM));
                            assertGoAway(pipe, 0, size == 5 ? Http2ErrorCode.PROTOCOL_ERROR : Http2ErrorCode.FRAME_SIZE_ERROR, null);
                            assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                        } finally {
                            pipe.channel().closeNow();
                            free(drainQueue(pipe.channelInbound()));
                            free(drainQueue(pipe.channelOutbound()));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void windowUpdateRequiresExactlyFourBytesOnAnyStream() throws Throwable {
        autoCloseNeta(neta -> {
            for (int streamId : new int[] { 0, 1 }) {
                for (int length : new int[] { 0, 3, 5 }) {
                    VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                    try {
                        List<HttpObject> received = receiveAndIntBound(pipe, Http2Frame.windowUpdate(streamId, new byte[length]));
                        try {
                            assertTrue(received.isEmpty());
                            assertGoAway(pipe, 0, Http2ErrorCode.FRAME_SIZE_ERROR, null);
                        } finally {
                            free(received);
                        }
                    } finally {
                        pipe.channel().closeNow();
                        free(drainQueue(pipe.channelInbound()));
                        free(drainQueue(pipe.channelOutbound()));
                    }
                }
            }
        });
    }

    @Test
    public void missingMandatoryFieldsUseFrameSizeErrorNotProtocolError() throws Throwable {
        autoCloseNeta(neta -> {
            for (Http2Frame frame : new Http2Frame[] { Http2Frame.headers(1, 0x24, new byte[4]), Http2Frame.headers(1, 0x0c, new byte[0]), Http2Frame.headers(1, 0x2c, new byte[5]), Http2Frame.data(1, 8, new byte[0]) }) {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                try {
                    receiveAndIntBound(pipe, frame);
                    assertGoAway(pipe, 0, Http2ErrorCode.FRAME_SIZE_ERROR, null);
                } finally {
                    pipe.channel().closeNow();
                }
            }
        });
    }
}
