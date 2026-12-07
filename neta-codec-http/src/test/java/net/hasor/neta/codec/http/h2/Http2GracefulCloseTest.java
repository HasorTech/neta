/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0},slots={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2GracefulCloseTest extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false, 1 }, new Object[] { false, 16 }, new Object[] { true, 1 }, new Object[] { true, 16 });
    }

    private final boolean server;
    private final int     slots;

    public Http2GracefulCloseTest(boolean server, int slots) {
        this.server = server;
        this.slots = slots;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ordinaryCloseAnnouncesTheProcessedPeerBoundary() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.exchange(false);
                h.pipe.channel().close().get(5, TimeUnit.SECONDS);

                h.assertGoaway(server ? 1 : 0, 0);
                assertEquals(1, h.closeNotifications.get());
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void acceptedPushIsIncludedButLocalPushDoesNotAdvanceThePeerBoundary() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.exchange(true);
                h.pipe.channel().close().get(5, TimeUnit.SECONDS);
                h.assertGoaway(server ? 1 : 2, 0);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitGoawayIsNotDuplicatedOrReplaced() throws Throwable {
        autoCloseNeta(manager -> {
            for (int code : new int[] { 0, 2 }) {
                try (Harness h = new Harness(manager)) {
                    h.exchange(false);
                    h.pipe.channel().fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, server ? 1 : 0, code, null));
                    h.pipe.channel().close().get(5, TimeUnit.SECONDS);
                    h.assertGoaway(server ? 1 : 0, code);
                }
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void decoderErrorIsNotFollowedByAnAutomaticSuccessGoaway() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.exchange(false);
                h.pipe.channel().receiveData(Http2Frame.ping(0, new byte[7]));
                h.pipe.channel().close().get(5, TimeUnit.SECONDS);
                h.assertGoaway(server ? 1 : 0, Http2ErrorCode.FRAME_SIZE_ERROR);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void encoderErrorIsNotFollowedByAnAutomaticSuccessGoaway() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.exchange(false);
                h.pipe.channel().fireEvent(Http2PriorityEvent.class, new Http2PriorityEvent(0, 0, 16, false));
                h.pipe.channel().close().get(5, TimeUnit.SECONDS);
                h.assertGoaway(server ? 1 : 0, Http2ErrorCode.PROTOCOL_ERROR);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void idleConnectionClosesWithAZeroPeerBoundary() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.pipe.channel().close().get(5, TimeUnit.SECONDS);
                h.assertGoaway(0, 0);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void repeatedCloseRequestsShareOneFarewell() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.exchange(false);
                h.blocked.set(true);
                var first = h.pipe.channel().close();
                assertTrue(h.outputBlocked.await(2, TimeUnit.SECONDS));
                var second = h.pipe.channel().close();
                assertThrows(TimeoutException.class, () -> second.get(100, TimeUnit.MILLISECONDS));
                h.blocked.set(false);
                first.get(5, TimeUnit.SECONDS);
                second.get(5, TimeUnit.SECONDS);

                h.assertGoaway(server ? 1 : 0, 0);
                assertEquals(1, h.closeNotifications.get());
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void continuationCompletesBeforeTheFarewell() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.exchange(false);
                if (server) {
                    h.request(3);
                }
                h.blockedType = Http2FrameType.CONTINUATION;
                h.blocked.set(true);
                HttpHeaders message;
                if (server) {
                    message = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK).streamId(3);
                } else {
                    FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/large");
                    request.scheme("https").streamId(3);
                    request.addHeader("host", "example.test");
                    message = request;
                }
                message.addHeader("x-large", "x".repeat(50000));
                h.pipe.channel().sendData(message).get(5, TimeUnit.SECONDS);
                assertTrue(h.outputBlocked.await(2, TimeUnit.SECONDS));
                List<Http2Frame> first = receiveAndOutBound(h.pipe);
                try {
                    assertEquals(1, first.size());
                    assertEquals(Http2FrameType.HEADERS, first.get(0).type());
                    assertFalse(Http2Flags.endHeaders(first.get(0).flags()));
                } finally {
                    free(first);
                }
                var closing = h.pipe.channel().close();
                assertThrows(TimeoutException.class, () -> closing.get(100, TimeUnit.MILLISECONDS));
                h.blocked.set(false);
                closing.get(5, TimeUnit.SECONDS);
                List<Http2Frame> rest = receiveAndOutBound(h.pipe);
                try {
                    boolean ended = false;
                    int goaways = 0;

                    for (Http2Frame frame : rest) {
                        if (!ended) {
                            assertEquals(Http2FrameType.CONTINUATION, frame.type());
                            ended = Http2Flags.endHeaders(frame.flags());
                        } else if (frame.type() == Http2FrameType.GOAWAY) {
                            goaways++;
                            assertEquals(server ? 3 : 0, readHttp2Int31(frame.payload(), frame.payloadOffset()));
                        } else {
                            assertEquals(Http2FrameType.DATA, frame.type());
                            assertEquals(0, frame.payloadLength());
                            assertTrue(Http2Flags.endStream(frame.flags()));
                        }
                    }

                    assertTrue(ended);
                    assertEquals(1, goaways);
                    assertEquals(Http2FrameType.GOAWAY, rest.get(rest.size() - 1).type());
                } finally {
                    free(rest);
                }
                h.assertHealthy();
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedGoawayDoesNotReplaceOurOwnFarewell() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.exchange(false);
                free(receiveAndOutBound(h.pipe, Http2Frame.goaway(ByteBuffer.allocate(8).putInt(server ? 0 : 1).putInt(0).array())));
                h.pipe.channel().close().get(5, TimeUnit.SECONDS);
                h.assertGoaway(server ? 1 : 0, 0);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void blockedFarewellMustDrainBeforeTheCloseFutureCompletes() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.exchange(false);
                h.blocked.set(true);
                var closing = h.pipe.channel().close();
                assertTrue(h.outputBlocked.await(2, TimeUnit.SECONDS), "farewell never reached the blocked sender");
                assertThrows(TimeoutException.class, () -> closing.get(100, TimeUnit.MILLISECONDS));
                assertTrue(h.pipe.channelOutbound().isEmpty());
                h.blocked.set(false);
                closing.get(5, TimeUnit.SECONDS);

                h.assertGoaway(server ? 1 : 0, 0);
                assertEquals(1, h.closeNotifications.get());
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void pendingBodyPrecedesTheFarewell() throws Throwable {
        this.pendingBody(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forceCloseReleasesPendingBodyWithoutAFarewell() throws Throwable {
        this.pendingBody(true);
    }

    private void pendingBody(boolean force) throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.exchange(false);
                if (server) {
                    h.request(3);
                }
                h.blocked.set(true);
                ByteBuf body = ByteBuf.wrap(new byte[32771]);
                HttpObject message;
                if (server) {
                    message = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, body).streamId(3);
                } else {
                    FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/upload", body);
                    request.scheme("https").streamId(3);
                    request.addHeader("host", "example.test");
                    message = request;
                }
                h.pipe.channel().sendData(message);
                assertTrue(h.outputBlocked.await(2, TimeUnit.SECONDS));
                if (force) {
                    h.pipe.channel().closeNow();
                    assertEquals(0, h.closeNotifications.get());
                } else {
                    var closing = h.pipe.channel().close();
                    assertThrows(TimeoutException.class, () -> closing.get(100, TimeUnit.MILLISECONDS));
                    assertEquals(0, h.closeNotifications.get());
                    h.blocked.set(false);
                    closing.get(5, TimeUnit.SECONDS);
                }
                assertEquals(0, body.refCnt());
                List<Http2Frame> frames = receiveAndOutBound(h.pipe);
                try {
                    if (force) {
                        assertTrue(frames.isEmpty(), frames.toString());
                    } else {
                        assertEquals(32771, frames.stream().filter(f -> f.type() == Http2FrameType.DATA).mapToInt(Http2Frame::payloadLength).sum());
                        assertEquals(Http2FrameType.GOAWAY, frames.get(frames.size() - 1).type());
                        assertEquals(1, frames.stream().filter(f -> f.type() == Http2FrameType.GOAWAY).count());
                        assertEquals(server ? 3 : 0, readHttp2Int31(frames.get(frames.size() - 1).payload(), 0));
                    }
                } finally {
                    free(frames);
                }
                if (!force) {
                    h.assertHealthy();
                }
            }
        });
    }

    private final class Harness implements AutoCloseable {
        private final VirtualPipe    pipe;
        private final HpackEncoder   peer               = new HpackEncoder(4096);
        private final AtomicBoolean  blocked            = new AtomicBoolean();
        private final CountDownLatch outputBlocked      = new CountDownLatch(1);
        private final AtomicInteger  closeNotifications = new AtomicInteger();
        private       int            blockedType        = -1;

        private Harness(NetManager manager) throws Throwable {
            pipe = openVirtualPipe(manager, ctx -> {
                ProtoConfig config = new ProtoConfig();
                config.setRcvSlotSize(slots);
                config.setSndSlotSize(slots);
                ctx.addLastEncoder("gate", config, new ProtoHandler<Http2Frame, Http2Frame>() {
                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() == SoCloseEvent.INSTANCE) {
                            closeNotifications.incrementAndGet();
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Http2Frame> src, ProtoSndQueue<Http2Frame> dst) {
                        while (src.hasMore() && dst.hasSlot()) {
                            if (blocked.get() && (blockedType < 0 || src.peekMessage().type() == blockedType)) {
                                outputBlocked.countDown();
                                return ProtoStatus.Stop;
                            }
                            assertTrue(dst.offerMessage(src.takeMessage()));
                        }
                        return ProtoStatus.Next;
                    }
                });
                ctx.addLast("h2", config, new Http2ObjectDuplex(server));
            }, server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
        }

        private void request(int id) throws Throwable {
            HttpHeaders fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/");
            try {
                free(receiveAndIntBound(pipe, Http2Frame.headers(id, 5, peer.encode(fields))));
            } finally {
                fields.release();
            }
        }

        private void response(int id) throws Throwable {
            if (server) {
                pipe.channel().sendData(new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK).streamId(id)).get(5, TimeUnit.SECONDS);
            } else {
                HttpHeaders fields = headers(":status", "200");
                try {
                    free(receiveAndIntBound(pipe, Http2Frame.headers(id, 5, peer.encode(fields))));
                } finally {
                    fields.release();
                }
            }
        }

        private void exchange(boolean push) throws Throwable {
            if (server) {
                request(1);
            } else {
                prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
            }
            if (push) {
                HttpHeaders fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/push");
                try {
                    if (server) {
                        pipe.channel().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, 2, fields));
                    } else {
                        byte[] block = peer.encode(fields);
                        free(receiveAndOutBound(pipe, Http2Frame.pushPromise(1, 4, ByteBuffer.allocate(4 + block.length).putInt(2).put(block).array())));
                    }
                } finally {
                    fields.release();
                }
                response(2);
            }
            response(1);
            pipe.channel().flush().get(5, TimeUnit.SECONDS);
            free(receiveAndOutBound(pipe));
            assertHealthy();
        }

        private void assertGoaway(long last, long code) {
            List<Http2Frame> frames = receiveAndOutBound(pipe);
            try {
                assertEquals(1, frames.size(), frames.toString());
                Http2Frame frame = frames.get(0);
                assertEquals(Http2FrameType.GOAWAY, frame.type());
                assertEquals(last, readHttp2Int31(frame.payload(), frame.payloadOffset()));
                assertEquals(code, readHttp2UnsignedInt(frame.payload(), frame.payloadOffset() + 4));
            } finally {
                free(frames);
            }
            assertHealthy();
        }

        private void assertHealthy() {
            assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
            assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
        }

        @Override
        public void close() throws Exception {
            blocked.set(false);
            pipe.channel().closeNow();
            try {
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            } catch (Throwable failure) {
                throw new AssertionError(failure);
            }
            SoEvent event;
            while ((event = pipe.channelEvents().poll()) != null) {
                if (event.getData() instanceof AbstractHttp2Event) {
                    ((AbstractHttp2Event) event.getData()).release();
                }
            }
        }
    }
}
