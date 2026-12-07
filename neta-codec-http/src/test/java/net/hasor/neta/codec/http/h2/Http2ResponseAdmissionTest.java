/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.SubscribeHolder;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "slots={0},staged={1},status={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2ResponseAdmissionTest extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (int slots : new int[] { 1, 16 }) {
            for (boolean staged : new boolean[] { false, true }) {
                for (int status : new int[] { 103, 200 }) {
                    result.add(new Object[] { slots, staged, status });
                }
            }
        }

        return result;
    }

    private final int     slots;
    private final boolean staged;
    private final int     status;

    public Http2ResponseAdmissionTest(int slots, boolean staged, int status) {
        this.slots = slots;
        this.staged = staged;
        this.status = status;
    }

    @Test
    public void unsolicitedResponsesDoNotReservePeerIdsOrChangeTheDictionary() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = this.open(neta);
            try {
                for (int id : new int[] { 1, 101 }) {
                    List<Http2Frame> frames = this.respond(pipe, id, this.status);
                    try {
                        assertTrue(frames.stream().noneMatch(frame -> frame.streamId() != 0), "an idle stream must emit neither HEADERS nor RST_STREAM");
                        Http2ResetEvent rejected = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                        assertNotNull(rejected, "missing local rejection");
                        assertEquals(id, rejected.streamId());
                        assertEquals(Http2ErrorCode.PROTOCOL_ERROR, rejected.errorCode());
                        assertFalse(rejected.isRemote());
                        pipe.channelEvents().clear();
                    } finally {
                        free(frames);
                    }
                }
                HpackEncoder requests = new HpackEncoder(4096);
                HpackDecoder responses = new HpackDecoder(4096, 8192);

                for (int id : new int[] { 1, 3, 101, 103 }) {
                    this.request(pipe, requests, id, true);
                    this.assertResponse(pipe, responses, id, 200);
                }
                this.assertHealthy(pipe);
            } finally {
                this.close(pipe);
            }
        });
    }

    @Test
    public void rejectedResponsesDoNotConsumeUnsentPushIds() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = this.open(neta);
            try {
                HpackEncoder requests = new HpackEncoder(4096);
                HpackDecoder output = new HpackDecoder(4096, 8192);
                this.request(pipe, requests, 1, true);
                for (int id : new int[] { 2, 100 }) {
                    List<Http2Frame> rejected = this.respond(pipe, id, this.status);
                    try {
                        assertTrue(rejected.stream().noneMatch(frame -> frame.streamId() != 0));
                        assertNotNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                        pipe.channelEvents().clear();
                    } finally {
                        free(rejected);
                    }
                }
                for (int id : new int[] { 2, 4, 100, 102 }) {
                    List<Http2Frame> frames = this.promise(pipe, id);
                    try {
                        Http2Frame promise = findFrame(frames, Http2FrameType.PUSH_PROMISE);
                        assertNotNull(promise, "rejected response must not reserve the push id " + id);
                        assertEquals(id, readHttp2Int31(promise.payload(), promise.payloadOffset()));
                        HttpHeaders decoded = output.decode(promise.payload(), promise.payloadOffset() + 4, promise.payloadLength() - 4);
                        try {
                            assertEquals("/pushed", decoded.getString(":path"));
                            assertEquals("shared-dictionary-value", decoded.getString("x-admission"));
                        } finally {
                            decoded.release();
                        }
                    } finally {
                        free(frames);
                    }
                    this.assertResponse(pipe, output, id, 200);
                }
                this.assertResponse(pipe, output, 1, 200);
                this.request(pipe, requests, 3, true);

                this.assertResponse(pipe, output, 3, 200);
                this.assertHealthy(pipe);
            } finally {
                this.close(pipe);
            }
        });
    }

    @Test
    public void rejectedResponseReleasesContentBeforeTheConnectionCloses() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = this.open(neta);
            ByteBuf body = ascii("unadmitted-body").retain();

            try {
                List<Http2Frame> frames;
                if (this.staged) {
                    frames = sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK).streamId(1), new DefaultLastHttpHeaders().streamId(1), new DefaultLastHttpContent(body).streamId(1));
                } else {
                    frames = sendAndOutBound(pipe, new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, body).streamId(1));
                }
                try {
                    assertTrue(frames.stream().noneMatch(frame -> frame.streamId() != 0));
                    assertNotNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                    assertEquals(1, body.refCnt(), "only the test's retained reference may remain");
                    assertFalse(pipe.channel().isClose());
                } finally {
                    free(frames);
                }
            } finally {
                this.close(pipe);
                body.release();
            }
        });
    }

    @Test
    public void responseMayPrecedeRequestBodyCompletion() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = this.open(neta);
            try {
                HpackEncoder requests = new HpackEncoder(4096);
                HpackDecoder responses = new HpackDecoder(4096, 8192);
                this.request(pipe, requests, 1, false);
                this.assertResponse(pipe, responses, 1, this.status);
                if (this.status < 200) {
                    this.assertResponse(pipe, responses, 1, 200);
                }
                free(receiveAndIntBound(pipe, Http2Frame.data(1, Http2Flags.END_STREAM, new byte[0])));
                this.request(pipe, requests, 3, true);

                this.assertResponse(pipe, responses, 3, 200);
                this.assertHealthy(pipe);
            } finally {
                this.close(pipe);
            }
        });
    }

    private VirtualPipe open(NetManager neta) throws Throwable {
        ProtoConfig config = new ProtoConfig();
        config.setRcvSlotSize(this.slots);
        config.setSndSlotSize(this.slots);
        VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("http", config, new Http2ObjectDuplex(true)), VrtSoConfig.asServer());
        free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
        return pipe;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void promiseObservationWaitsForTheActiveVirtualWriter() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = this.open(manager);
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
                    Thread.currentThread().interrupt();
                    failure.compareAndSet(null, error);
                }
            });
            Thread writer = new Thread(() -> {
                try {
                    pipe.channel().receiveData(Http2Frame.ping(0, new byte[8]));
                } catch (Throwable error) {
                    failure.compareAndSet(null, error);
                }
            }, "http2-promise-writer-test");
            writer.setDaemon(true);
            ExecutorService verifier = Executors.newSingleThreadExecutor();
            Future<?> check = null;

            try {
                this.request(pipe, new HpackEncoder(4096), 1, true);
                free(this.respond(pipe, 2, this.status));
                writer.start();
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                CountDownLatch checking = new CountDownLatch(1);
                check = verifier.submit(() -> {
                    checking.countDown();
                    List<Http2Frame> frames = null;
                    try {
                        frames = this.promise(pipe, 2);
                        Http2Frame promise = findFrame(frames, Http2FrameType.PUSH_PROMISE);
                        assertNotNull(promise, "promise output must be complete before it is inspected");
                        assertEquals(2, readHttp2Int31(promise.payload(), promise.payloadOffset()));
                    } catch (Throwable error) {
                        throw new AssertionError(error);
                    } finally {
                        if (frames != null) {
                            free(frames);
                        }
                    }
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
                this.close(pipe);
            }
        });
    }

    private List<Http2Frame> promise(VirtualPipe pipe, int id) throws Exception {
        HttpHeaders fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/pushed", "x-admission", "shared-dictionary-value");
        try {
            pipe.channel().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, id, fields));
        } finally {
            fields.release();
        }
        // Event dispatch does not wait for an already active transport writer.
        pipe.channel().flush().get(5, TimeUnit.SECONDS);
        return receiveAndOutBound(pipe);
    }

    private List<Http2Frame> respond(VirtualPipe pipe, int id, int code) throws Throwable {
        if (this.staged) {
            DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
            fields.addHeader("x-admission", "shared-dictionary-value");
            return sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(code)).streamId(id), fields.streamId(id), new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(id));
        }

        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(code));
        response.addHeader("x-admission", "shared-dictionary-value");
        return sendAndOutBound(pipe, response.streamId(id));
    }

    private void request(VirtualPipe pipe, HpackEncoder encoder, int id, boolean end) throws Throwable {
        HttpHeaders fields = headers(":method", "POST", ":scheme", "https", ":authority", "example.test", ":path", "/");
        try {
            List<HttpObject> objects = receiveAndIntBound(pipe, Http2Frame.headers(id, Http2Flags.END_HEADERS | (end ? Http2Flags.END_STREAM : 0), encoder.encode(fields)));
            try {
                assertTrue(objects.stream().anyMatch(item -> item instanceof HttpRequest && item.streamId() == id), "request must remain admissible");
            } finally {
                free(objects);
            }
        } finally {
            fields.release();
        }
    }

    private void assertResponse(VirtualPipe pipe, HpackDecoder decoder, int id, int code) throws Throwable {
        List<Http2Frame> frames = this.respond(pipe, id, code);
        try {
            Http2Frame frame = findFrame(frames, Http2FrameType.HEADERS);
            assertNotNull(frame, "missing response");
            assertEquals(id, frame.streamId());
            assertNull(findFrame(frames, Http2FrameType.RST_STREAM));
            HttpHeaders fields = decoder.decode(frame.payload(), frame.payloadOffset(), frame.payloadLength());
            try {
                assertEquals(Integer.toString(code), fields.getString(":status"));
                assertEquals("shared-dictionary-value", fields.getString("x-admission"));
            } finally {
                fields.release();
            }
        } finally {
            free(frames);
        }
    }

    private void assertHealthy(VirtualPipe pipe) {
        assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
        assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
        assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
        assertFalse(pipe.channel().isClose());
    }

    private void close(VirtualPipe pipe) {
        pipe.channel().closeNow();
        free(drainQueue(pipe.channelInbound()));
        free(drainQueue(pipe.channelOutbound()));
    }
}
