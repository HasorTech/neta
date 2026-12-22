/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2PushStreamTest extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean oneSlot;

    public Http2PushStreamTest(boolean oneSlot) {
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void reservedPushWaitsForQuotaAndCompletedPushReleasesIt() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, null, false);
            try {
                free(receiveAndOutBound(pipe, setting(3, 0)));
                promise(pipe, 1, 2, "GET", null);
                promise(pipe, 1, 4, "GET", null);
                // fireEvent does not wait for the single send slot to drain and admit the second frame.
                assertTrue(waitUntil(() -> pipe.channelOutbound().stream().filter(frame -> frame instanceof Http2Frame f && f.type() == Http2FrameType.PUSH_PROMISE).count() >= 2, 2000), "Both promises must reach the wire while response quota is zero");
                List<Http2Frame> promises = receiveAndOutBound(pipe);
                try {
                    assertEquals(2, promises.stream().filter(f -> f.type() == Http2FrameType.PUSH_PROMISE).count());
                } finally {
                    free(promises);
                }
                ByteBuf first = ascii("first").retain();
                ByteBuf second = ascii("second").retain();

                try {
                    assertNoHeaders(sendAndOutBound(pipe, response(2, first), response(4, second)));
                    assertEquals(2, first.refCnt());
                    assertEquals(2, second.refCnt());

                    List<Http2Frame> resumed = receiveAndOutBound(pipe, setting(3, 1));
                    try {
                        assertEquals(2, resumed.stream().filter(f -> f.type() == Http2FrameType.HEADERS).count());
                        assertEquals(11, resumed.stream().filter(f -> f.type() == Http2FrameType.DATA).mapToInt(Http2Frame::payloadLength).sum());
                        assertEquals(1, first.refCnt());
                        assertEquals(1, second.refCnt());
                    } finally {
                        free(resumed);
                    }
                } finally {
                    pipe.channel().closeNow();
                    first.release();
                    second.release();
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void promisedIdsAreEvenIncreasingAndNotReusableAfterReset() throws Throwable {
        for (long id : new long[] { 0, 3, 2147483648L, 2, 4 }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, null, false);
                try {
                    promise(pipe, 1, 4, "GET", null);
                    free(receiveAndOutBound(pipe));
                    pipe.channel().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(4, Http2ErrorCode.CANCEL));
                    free(receiveAndOutBound(pipe));
                    promise(pipe, 1, id, "GET", null);
                    assertNoPush(receiveAndOutBound(pipe));
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void promiseNeedsAnOpenClientInitiatedParent() throws Throwable {
        for (int parent : new int[] { 0, 2, 3, 1 }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, null, false);
                try {
                    if (parent == 1) {
                        free(sendAndOutBound(pipe, response(1, ByteBuf.EMPTY)));
                    }
                    promise(pipe, parent, 4, "GET", null);
                    assertNoPush(receiveAndOutBound(pipe));
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unsafeIncompleteAndContentBearingPromisesNeverReachWire() throws Throwable {
        for (String method : new String[] { "POST", "OPTIONS", "CONNECT", "get", "GET" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, null, false);
                try {
                    promise(pipe, 1, 2, method, StringUtils.equals("GET", method) ? "1" : null);
                    assertNoPush(receiveAndOutBound(pipe));
                    assertFalse(pipe.channel().isClose());

                    List<Http2Frame> response = sendAndOutBound(pipe, response(1, ByteBuf.EMPTY));
                    try {
                        assertNotNull(findFrame(response, Http2FrameType.HEADERS));
                    } finally {
                        free(response);
                    }
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void pushResponseCannotOpenAnUnpromisedStream() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, null, false);
            try {
                assertNoHeaders(sendAndOutBound(pipe, response(2, ByteBuf.EMPTY)));
                assertFalse(pipe.channel().isClose());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void queuedPromiseIsDiscardedBeforeCompressionOnCancelDisableOrGoaway() throws Throwable {
        for (int cancel : new int[] { 0, 1, 2, 3 }) {
            autoCloseNeta(neta -> {
                AtomicBoolean paused = new AtomicBoolean();
                VirtualPipe pipe = open(neta, paused, false);

                try {
                    paused.set(true);
                    pipe.channel().fireEvent(Http2PingEvent.class, new Http2PingEvent(0));
                    promise(pipe, 1, 2, "GET", null);
                    if (cancel < 2) {
                        pipe.channel().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(cancel == 0 ? 2 : 1, Http2ErrorCode.CANCEL));
                    } else if (cancel == 2) {
                        free(receiveAndOutBound(pipe, setting(2, 0)));
                    } else {
                        free(receiveAndOutBound(pipe, Http2Frame.goaway(ByteBuffer.allocate(8).putInt(Integer.MAX_VALUE).putInt(0).array())));
                    }
                    paused.set(false);
                    pipe.channel().flush().get(5, TimeUnit.SECONDS);
                    List<Http2Frame> frames = receiveAndOutBound(pipe);
                    try {
                        assertNull(findFrame(frames, Http2FrameType.PUSH_PROMISE));
                        assertTrue(frames.stream().noneMatch(f -> f.type() == Http2FrameType.RST_STREAM && f.streamId() == 2));
                        assertFalse(pipe.channel().isClose());
                    } finally {
                        free(frames);
                    }
                    if (cancel != 3) {
                        free(receiveAndOutBound(pipe, setting(2, 1)));
                        HttpHeaders request = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/next");
                        try {
                            free(receiveAndIntBound(pipe, Http2Frame.headers(3, 5, encodeHeaders(request))));
                        } finally {
                            request.release();
                        }
                        promise(pipe, 3, 4, "GET", null);
                        pipe.channel().flush().get(5, TimeUnit.SECONDS);
                        List<Http2Frame> next = receiveAndOutBound(pipe);
                        try {
                            Http2Frame frame = findFrame(next, Http2FrameType.PUSH_PROMISE);
                            assertNotNull(frame);
                            assertEquals(3, frame.streamId());
                            assertEquals(4, readHttp2Int31(frame.payload(), frame.payloadOffset()));
                            HttpHeaders decoded = new HpackDecoder(4096, 65536).decode(frame.payload(), frame.payloadOffset() + 4, frame.payloadLength() - 4);
                            assertEquals("/pushed", decoded.getString(":path"));
                            decoded.release();
                        } finally {
                            free(next);
                        }
                    }
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void pushDeliveryWaitsForTheActiveVirtualWriter() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, null, false);
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            var holder = pipe.interceptWrite(payload -> payload.isOutbound() && payload.getData() instanceof Http2Frame && ((Http2Frame) payload.getData()).type() == Http2FrameType.PING, payload -> {
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        failure.compareAndSet(null, new AssertionError("writer was not released"));
                    }
                } catch (InterruptedException error) {
                    failure.compareAndSet(null, error);
                    Thread.currentThread().interrupt();
                }
            });
            Thread writer = new Thread(() -> {
                try {
                    pipe.channel().fireEvent(Http2PingEvent.class, new Http2PingEvent(0));
                } catch (Throwable error) {
                    failure.compareAndSet(null, error);
                }
            }, "http2-push-writer-test");
            writer.setDaemon(true);
            try {
                free(receiveAndOutBound(pipe));
                writer.start();
                assertTrue(entered.await(5, TimeUnit.SECONDS), "writer did not enter its transport callback");
                promise(pipe, 1, 2, "GET", null);
                List<Http2Frame> early = receiveAndOutBound(pipe);
                try {
                    assertNull(findFrame(early, Http2FrameType.PUSH_PROMISE), "event completion is not transport completion");
                } finally {
                    free(early);
                }
                net.hasor.cobble.concurrent.future.Future<?> completion = pipe.channel().flush();
                assertFalse(completion.isDone(), "flush completed before the preceding writer");
                release.countDown();
                completion.get(5, TimeUnit.SECONDS);
                writer.join(5000);

                assertFalse(writer.isAlive());
                assertNull(failure.get());

                List<Http2Frame> delivered = receiveAndOutBound(pipe);
                try {
                    assertEquals(1, delivered.stream().filter(frame -> frame.type() == Http2FrameType.PUSH_PROMISE).count());
                    Http2Frame frame = findFrame(delivered, Http2FrameType.PUSH_PROMISE);
                    assertEquals(1, frame.streamId());
                    assertEquals(2, readHttp2Int31(frame.payload(), frame.payloadOffset()));
                } finally {
                    free(delivered);
                }

                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                release.countDown();
                writer.join(5000);
                holder.close();
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancelMidPromiseFinishesCompressionBlockBeforeReset() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicBoolean paused = new AtomicBoolean();
            VirtualPipe pipe = open(neta, paused, true);

            try {
                HttpHeaders headers = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/pushed", "x-large", "v".repeat(60000));
                try {
                    pipe.channel().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, 2, headers));
                } finally {
                    headers.release();
                }
                List<Http2Frame> all = new ArrayList<>(receiveAndOutBound(pipe));
                assertTrue(paused.get());
                pipe.channel().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(2, Http2ErrorCode.CANCEL));
                assertTrue(receiveAndOutBound(pipe).isEmpty());
                paused.set(false);
                pipe.channel().flush().get(5, TimeUnit.SECONDS);
                all.addAll(receiveAndOutBound(pipe));
                try {
                    ByteArrayOutputStream block = new ByteArrayOutputStream();
                    boolean ended = false;
                    int resets = 0;

                    for (Http2Frame frame : all) {
                        if (frame.type() == Http2FrameType.PUSH_PROMISE || frame.type() == Http2FrameType.CONTINUATION) {
                            assertFalse(ended);
                            int prefix = frame.type() == Http2FrameType.PUSH_PROMISE ? 4 : 0;
                            block.write(frame.payload(), frame.payloadOffset() + prefix, frame.payloadLength() - prefix);
                            ended = Http2Flags.endHeaders(frame.flags());
                        } else if (frame.type() == Http2FrameType.RST_STREAM) {
                            assertTrue(ended);
                            assertEquals(2, frame.streamId());
                            resets++;
                        }
                    }

                    assertTrue(ended);
                    assertEquals(1, resets);
                    byte[] bytes = block.toByteArray();
                    HttpHeaders decoded = new HpackDecoder(4096, 131072).decode(bytes, 0, bytes.length);
                    assertEquals("v".repeat(60000), decoded.getString("x-large"));
                    decoded.release();
                } finally {
                    free(all);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedReceivedPromisesResetOnlyThePromisedStreamAndKeepDictionary() throws Throwable {
        for (int invalid = 0; invalid < 6; invalid++) {
            final int variant = invalid;
            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(false)), VrtSoConfig.asClient());
                try {
                    free(sendAndOutBound(pipe, new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/", ByteBuf.EMPTY).scheme("https")));
                    HpackEncoder encoder = new HpackEncoder(4096);
                    HttpHeaders bad = headers(":method", variant == 0 ? "POST" : "GET", ":scheme", "https");
                    if (variant != 1) {
                        bad.addHeader(":authority", "example.test");
                    }
                    if (variant != 2) {
                        bad.addHeader(":path", "/pushed");
                    }
                    if (variant == 3) {
                        bad.addHeader("content-length", "1");
                    } else if (variant == 4) {
                        bad.addHeader(":method", "GET");
                    } else if (variant == 5) {
                        bad.addHeader("connection", "close");
                    }
                    bad.addHeader("x-dictionary", "must-survive-refusal");
                    try {
                        byte[] block = encoder.encode(bad);
                        List<Http2Frame> output = receiveAndOutBound(pipe, pushFrames(block, 2));

                        try {
                            Http2Frame reset = findFrame(output, Http2FrameType.RST_STREAM);
                            assertNotNull(reset);
                            assertEquals(2, reset.streamId());
                            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, readHttp2UnsignedInt(reset.payload(), reset.payloadOffset()));
                            assertNull(findFrame(output, Http2FrameType.GOAWAY));
                            assertNull(findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class));
                        } finally {
                            free(output);
                        }
                    } finally {
                        bad.release();
                    }
                    HttpHeaders good = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/pushed", "x-dictionary", "must-survive-refusal");
                    try {
                        free(receiveAndOutBound(pipe, pushFrames(encoder.encode(good), 4)));
                        Http2PushPromiseEvent event = findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class);
                        assertNotNull(event);
                        assertEquals(4, event.promisedStreamId());
                        assertEquals("must-survive-refusal", event.headers().getString("x-dictionary"));
                        event.release();
                        assertFalse(pipe.channel().isClose());
                    } finally {
                        good.release();
                    }
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedHeadPromiseRetainsNoBodySemantics() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(false)), VrtSoConfig.asClient());
            HttpHeaders fields = headers(":method", "HEAD", ":scheme", "https", ":authority", "example.test", ":path", "/pushed");
            HttpHeaders response = headers(":status", "200", "content-length", "99");

            try {
                free(sendAndOutBound(pipe, new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/", ByteBuf.EMPTY).scheme("https")));
                HpackEncoder encoder = new HpackEncoder(4096);
                free(receiveAndOutBound(pipe, pushFrames(encoder.encode(fields), 2)));
                Http2PushPromiseEvent event = findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class);
                assertNotNull(event);
                event.release();
                List<HttpObject> objects = receiveAndIntBound(pipe, Http2Frame.headers(2, 5, encoder.encode(response)));
                try {
                    assertTrue(objects.stream().anyMatch(item -> item instanceof HttpResponse));
                    assertTrue(objects.stream().anyMatch(item -> item instanceof LastHttpContent));
                    assertTrue(objects.stream().noneMatch(HttpObject::isBad));
                    assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                } finally {
                    free(objects);
                }
            } finally {
                fields.release();
                response.release();
                close(pipe);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedPromiseCannotUseAnotherPushAsItsParent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(false)), VrtSoConfig.asClient());
            HttpHeaders fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/pushed");
            HttpHeaders response = headers(":status", "200");

            try {
                free(sendAndOutBound(pipe, new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/", ByteBuf.EMPTY).scheme("https")));
                HpackEncoder encoder = new HpackEncoder(4096);
                free(receiveAndOutBound(pipe, pushFrames(encoder.encode(fields), 2)));
                Http2PushPromiseEvent event = findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class);
                assertNotNull(event);
                event.release();
                free(receiveAndIntBound(pipe, Http2Frame.headers(2, 4, encoder.encode(response))));
                byte[] block = encoder.encode(fields);
                byte[] payload = ByteBuffer.allocate(4 + block.length).putInt(4).put(block).array();
                pipe.channel().receiveData(Http2Frame.pushPromise(2, 4, payload));
                assertGoAway(pipe, 2, Http2ErrorCode.PROTOCOL_ERROR, "PUSH_PROMISE");
            } finally {
                fields.release();
                response.release();
                close(pipe);
            }
        });
    }

    private Object[] pushFrames(byte[] block, int promised) {
        int split = this.oneSlot ? block.length / 2 : block.length;
        byte[] payload = ByteBuffer.allocate(4 + split).putInt(promised).put(block, 0, split).array();
        Http2Frame first = Http2Frame.pushPromise(1, this.oneSlot ? 0 : 4, payload);
        return this.oneSlot ? new Http2Frame[] { first, new Http2Frame(Http2FrameType.CONTINUATION, 4, 1, Arrays.copyOfRange(block, split, block.length)) } : new Http2Frame[] { first };
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedEventReleasesDecodedFieldsButLocalEventBorrowsCallerFields() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(false)), VrtSoConfig.asClient());
            HttpHeaders fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/pushed");

            try {
                Http2PushPromiseEvent local = new Http2PushPromiseEvent(1, 2, fields);
                local.release();
                assertEquals(4, fields.headerSize());
                free(sendAndOutBound(pipe, new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/", ByteBuf.EMPTY).scheme("https")));
                free(receiveAndOutBound(pipe, pushFrames(encodeHeaders(fields), 2)));
                Http2PushPromiseEvent received = findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class);
                assertNotNull(received);
                HttpHeaders decoded = received.headers();
                assertEquals(4, decoded.headerSize());
                received.release();
                assertEquals(0, decoded.headerSize());
                received.release();
                assertEquals(4, fields.headerSize());
            } finally {
                fields.release();
                close(pipe);
            }
        });
    }

    private VirtualPipe open(NetManager neta, AtomicBoolean paused, boolean pauseAfterPush) throws Throwable {
        VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
            if (this.oneSlot || paused != null) {
                ProtoConfig config = new ProtoConfig();
                config.setSndSlotSize(1);
                ctx.addLastEncoder("gate", config, (context, src, dst) -> {
                    while ((paused == null || !paused.get()) && src.hasMore() && dst.hasSlot()) {
                        Http2Frame frame = (Http2Frame) src.takeMessage();
                        dst.offerMessage(frame);
                        if (pauseAfterPush && frame.type() == Http2FrameType.PUSH_PROMISE && !Http2Flags.endHeaders(frame.flags())) {
                            paused.set(true);
                        }
                    }
                    return ProtoStatus.Next;
                });
            }
            ctx.addLast("h2", new Http2ObjectDuplex(true));
        }, VrtSoConfig.asServer());
        free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
        HttpHeaders fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/");
        try {
            free(receiveAndIntBound(pipe, Http2Frame.headers(1, 5, encodeHeaders(fields))));
        } finally {
            fields.release();
        }
        return pipe;
    }

    private static void promise(VirtualPipe pipe, long parent, long promised, String method, String length) throws Throwable {
        HttpHeaders fields = headers(":method", method, ":scheme", "https", ":authority", "example.test", ":path", "/pushed");
        if (length != null) {
            fields.addHeader("content-length", length);
        }
        try {
            pipe.channel().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(parent, promised, fields));
        } finally {
            fields.release();
        }
    }

    private static FullHttpResponse response(long id, ByteBuf body) {
        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, body);
        response.streamId(id);
        return response;
    }

    private static Http2Frame setting(int id, int value) {
        return Http2Frame.settings(0, ByteBuffer.allocate(6).putShort((short) id).putInt(value).array());
    }

    private static void assertNoHeaders(List<Http2Frame> frames) {
        try {
            assertNull(findFrame(frames, Http2FrameType.HEADERS));
            assertNull(findFrame(frames, Http2FrameType.DATA));
        } finally {
            free(frames);
        }
    }

    private static void assertNoPush(List<Http2Frame> frames) {
        try {
            assertNull(findFrame(frames, Http2FrameType.PUSH_PROMISE));
        } finally {
            free(frames);
        }
    }

    private void close(VirtualPipe pipe) {
        pipe.channel().closeNow();
        free(drainQueue(pipe.channelInbound()));
        free(drainQueue(pipe.channelOutbound()));
    }
}
