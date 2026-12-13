/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.routing.ProtoPartitionControl;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0},oneSlot={1},nested={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2PartitionLifecycleTest extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean server : new boolean[] { false, true }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (boolean nested : new boolean[] { false, true }) {
                    result.add(new Object[] { server, oneSlot, nested });
                }
            }
        }

        return result;
    }

    private final boolean server;
    private final boolean oneSlot;
    private final boolean nested;

    public Http2PartitionLifecycleTest(boolean server, boolean oneSlot, boolean nested) {
        this.server = server;
        this.oneSlot = oneSlot;
        this.nested = nested;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fragmentedBodySurvivesPeerEndAfterLocalEnd() throws Throwable {
        try (Exchange exchange = new Exchange()) {
            exchange.begin(1);
            exchange.data(1, false, "ab");
            assertNull(exchange.bodies.get(1L));

            exchange.data(1, true, "cd");

            assertEquals("abcd", exchange.bodies.get(1L), exchange.errors());
            assertEquals(1, exchange.created.get(1L).get());
            assertEquals(1, exchange.closed.get(1L).get());
            assertFalse(exchange.control.contains(PartitionKey.newKey(1)));
            exchange.assertHealthy();

            exchange.smallExchange(3);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerEndWaitsForTheBlockedConsumerWithoutRecreatingThePartition() throws Throwable {
        try (Exchange exchange = new Exchange()) {
            exchange.paused = true;
            exchange.begin(1);
            exchange.data(1, false, "ab");
            exchange.data(1, true, "cd");

            assertNull(exchange.bodies.get(1L));
            assertEquals(0, exchange.closed.get(1L).get(), "unconsumed message must retain its partition");
            assertTrue(exchange.control.contains(PartitionKey.newKey(1)));
            exchange.paused = false;
            TestReceiveEvent.publish(exchange.consumers.get(1L));

            assertTrue(waitUntil(() -> StringUtils.equals("abcd", exchange.bodies.get(1L)), 1000), exchange.errors());
            assertEquals(1, exchange.created.get(1L).get());
            assertTrue(waitUntil(() -> !exchange.control.contains(PartitionKey.newKey(1)), 1000));
            assertEquals(1, exchange.closed.get(1L).get());
            exchange.assertHealthy();

            exchange.smallExchange(3);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completeMessageBeforePartitionCreationStillClosesExactlyOnce() throws Throwable {
        if (!this.server) {
            // Stream 1 of a client upgrade has no HTTP/2 outbound END_STREAM frame.
            try (Exchange exchange = new Exchange()) {
                acceptH2cUpgrade(exchange.pipe);
                exchange.receiveHeaders(1);
                exchange.data(1, true, "body");

                assertEquals("body", exchange.bodies.get(1L), exchange.errors());
                assertEquals(1, exchange.closed.get(1L).get(), "h2c upgrade retained stream 1");
                assertFalse(exchange.control.contains(PartitionKey.newKey(1)));
                exchange.assertHealthy();
            }
        }

        for (boolean explicit : new boolean[] { false, true }) {
            try (Exchange exchange = new Exchange()) {
                exchange.emptyExchange(explicit);
                assertEquals("", exchange.bodies.get(1L), exchange.errors());
                assertEquals(1, exchange.created.get(1L).get());
                assertEquals(1, exchange.closed.get(1L).get(), "completed partition retained");
                assertFalse(exchange.control.contains(PartitionKey.newKey(1)));
                exchange.assertHealthy();

                exchange.smallExchange(3);
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void interleavedCompletedInputReachesLateSingleSlotPartitions() throws Throwable {
        try (Exchange exchange = new Exchange(false, true)) {
            if (!this.server) {
                for (int i = 0; i < 2; i++) {
                    var request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/", ByteBuf.EMPTY);
                    request.scheme("https");
                    request.setHeader("host", "example.test");
                    exchange.pipe.channel().sendData(request).get();
                }
                free(drainQueue(exchange.pipe.channelOutbound()));
            }
            exchange.receiveHeaders(1);
            exchange.receiveHeaders(3);

            exchange.data(1, false, "ab");
            exchange.data(3, false, "12");
            exchange.data(1, true, "cd");
            exchange.data(3, true, "34");

            Http2DecoderContent connection = exchange.pipe.channel().findProtoContext(Http2DecoderContent.class);
            assertTrue(connection.getStream(1).isTerminalObjectPublished());
            assertTrue(connection.getStream(3).isTerminalObjectPublished());
            if (!this.server) {
                assertEquals(Http2StreamState.CLOSED, connection.getStream(1).state());
                assertEquals(Http2StreamState.CLOSED, connection.getStream(3).state());
            }
            assertFalse(exchange.control.contains(PartitionKey.newKey(1)));
            assertFalse(exchange.control.contains(PartitionKey.newKey(3)));

            // Hold stream 3's tail in the parent while stream 1 completes.
            exchange.holdUpstream = false;
            TestReceiveEvent.publish(exchange.upstream);
            assertTrue(waitUntil(() -> exchange.bodies.containsKey(1L), 1000), exchange.errors());
            assertFalse(exchange.bodies.containsKey(3L));
            assertTrue(exchange.control.contains(PartitionKey.newKey(3)));
            if (this.server) {
                assertEquals(0, exchange.closed.get(1L).get());
                exchange.respond(1);
            }
            // Even with both protocol directions closed, the ordered marker is still upstream.
            assertTrue(exchange.control.contains(PartitionKey.newKey(1)));
            assertFalse(exchange.control.isClose(PartitionKey.newKey(1)));
            exchange.holdUpstream = false;
            TestReceiveEvent.publish(exchange.upstream);
            assertTrue(waitUntil(() -> !exchange.control.contains(PartitionKey.newKey(1)), 1000), "stream 1 waited for stream 3");
            assertTrue(exchange.control.contains(PartitionKey.newKey(3)));

            exchange.holdUpstream = false;
            TestReceiveEvent.publish(exchange.upstream);
            assertTrue(waitUntil(() -> exchange.bodies.size() == 2, 1000), exchange.errors());
            assertEquals(Map.of(1L, "abcd", 3L, "1234"), exchange.bodies);
            if (this.server) {
                assertEquals(0, exchange.closed.get(3L).get());
                exchange.respond(3);
            }

            for (long id : new long[] { 1, 3 }) {
                assertTrue(waitUntil(() -> !exchange.control.contains(PartitionKey.newKey(id)), 1000));
                assertEquals(1, exchange.created.get(id).get());
                assertEquals(1, exchange.closed.get(id).get());
            }
            exchange.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void implicitLocalEndStillWaitsForAnOrdinaryPeerResponse() throws Throwable {
        for (boolean streamLocalManager : new boolean[] { false, true }) {
            try (Exchange exchange = new Exchange(streamLocalManager)) {
                exchange.begin(1, false);
                exchange.consumers.get(1L).sendData(new DefaultLastHttpContent(ascii("done"))).get();
                free(receiveAndOutBound(exchange.pipe));

                assertEquals(0, exchange.closed.get(1L).get(), "implicit stream id must not turn an ordinary stream into a push");
                assertTrue(exchange.control.contains(PartitionKey.newKey(1)));

                exchange.data(1, true, "next");

                assertEquals("next", exchange.bodies.get(1L), exchange.errors());
                assertEquals(1, exchange.created.get(1L).get());
                assertEquals(1, exchange.closed.get(1L).get());
                assertFalse(exchange.control.contains(PartitionKey.newKey(1)));
                exchange.assertHealthy();

                exchange.smallExchange(3);
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void pushedResponseClosesWithoutAnOppositeDirectionMessage() throws Throwable {
        this.pushedResponseCompletes(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverGoawayPreservesTheOppositeDirectionPush() throws Throwable {
        this.pushedResponseCompletes(true);
    }

    private void pushedResponseCompletes(boolean goaway) throws Throwable {
        for (boolean streamLocalManager : new boolean[] { false, true }) {
            try (Exchange exchange = new Exchange(streamLocalManager)) {
                if (server) {
                    HttpHeaders request = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/");
                    try {
                        free(receiveAndOutBound(exchange.pipe, Http2Frame.headers(1, 5, exchange.peer.encode(request))));
                    } finally {
                        request.release();
                    }
                } else {
                    prepareHttp2ResponseDecoder(exchange.pipe, 1, HttpMethod.GET, "/");
                }
                HttpHeaders promise = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/pushed");
                try {
                    if (server) {
                        exchange.pipe.channel().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, 2, promise));
                        free(receiveAndOutBound(exchange.pipe));
                        exchange.pipe.channel().sendData(new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK).streamId(2)).get();
                        exchange.sendOpenHeaders(2);
                        free(receiveAndOutBound(exchange.pipe));
                    } else {
                        byte[] block = exchange.peer.encode(promise);
                        byte[] payload = java.nio.ByteBuffer.allocate(4 + block.length).putInt(2).put(block).array();
                        free(receiveAndOutBound(exchange.pipe, Http2Frame.pushPromise(1, Http2Flags.END_HEADERS, payload)));
                        Http2PushPromiseEvent received = findEvent(exchange.pipe.channelEvents(), Http2PushPromiseEvent.class);
                        assertNotNull(received);
                        received.release();
                        exchange.pipe.channelEvents().clear();
                        HttpHeaders response = headers(":status", "200", "content-length", "4");
                        try {
                            free(receiveAndOutBound(exchange.pipe, Http2Frame.headers(2, Http2Flags.END_HEADERS, exchange.peer.encode(response))));
                        } finally {
                            response.release();
                        }
                    }
                } finally {
                    promise.release();
                }

                assertEquals(1, exchange.created.get(2L).get());
                assertEquals(0, exchange.closed.get(2L).get());
                if (goaway) {
                    if (server) {
                        exchange.pipe.channel().fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, 1, 0, new byte[0]));
                        exchange.pipe.channel().flush().get();
                        free(receiveAndOutBound(exchange.pipe));
                    } else {
                        free(receiveAndOutBound(exchange.pipe, Http2Frame.goaway(java.nio.ByteBuffer.allocate(8).putInt(1).putInt(0).array())));
                    }
                    assertEquals(0, exchange.closed.get(2L).get(), "server GOAWAY must not discard a pushed response");
                }
                if (server) {
                    exchange.consumers.get(2L).sendData(new DefaultHttpContent(ascii("ab"))).get();
                    exchange.consumers.get(2L).sendData(new DefaultLastHttpContent(ascii("cd"))).get();
                    List<Http2Frame> frames = receiveAndOutBound(exchange.pipe);
                    try {
                        assertEquals(4, frames.stream().filter(frame -> frame.type() == Http2FrameType.DATA).mapToInt(Http2Frame::payloadLength).sum());
                        assertTrue(Http2Flags.endStream(frames.get(frames.size() - 1).flags()));
                    } finally {
                        free(frames);
                    }
                } else {
                    exchange.paused = true;
                    exchange.data(2, false, "ab");
                    exchange.data(2, true, "cd");

                    assertNull(exchange.bodies.get(2L));
                    assertEquals(0, exchange.closed.get(2L).get(), "push data must drain before closure");
                    exchange.paused = false;
                    TestReceiveEvent.publish(exchange.consumers.get(2L));
                    assertEquals("abcd", exchange.bodies.get(2L));
                }

                assertEquals(1, exchange.closed.get(2L).get(), "completed push partition retained, streamLocalManager=" + streamLocalManager);
                assertFalse(exchange.control.contains(PartitionKey.newKey(2)));
                exchange.assertHealthy();
                if (!goaway) {
                    exchange.smallExchange(3);
                }
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void peerResetDoesNotRecreateTheCanceledPartition() throws Throwable {
        try (Exchange exchange = new Exchange()) {
            exchange.begin(1);
            exchange.data(1, false, "ab");
            List<Http2Frame> output = receiveAndOutBound(exchange.pipe, Http2Frame.rstStream(1, new byte[] { 0, 0, 0, 8 }));
            try {
                assertNull(findFrame(output, Http2FrameType.RST_STREAM), "must not reset in response to a reset");
            } finally {
                free(output);
            }

            assertNull(exchange.bodies.get(1L));
            assertEquals(Boolean.FALSE, exchange.completedOnReset.get(1L));
            assertEquals(1, exchange.created.get(1L).get(), "canceled partition recreated");
            assertEquals(1, exchange.closed.get(1L).get());
            assertFalse(exchange.control.contains(PartitionKey.newKey(1)));
            exchange.assertHealthy();

            exchange.smallExchange(3);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void noErrorResetPreservesTheCompleteClientResponseButCancelsServerWork() throws Throwable {
        assertFalse(new Http2ResetEvent(1, Http2ErrorCode.NO_ERROR).isResponseComplete());
        try (Exchange exchange = new Exchange()) {
            exchange.paused = true;
            exchange.begin(1, false);
            exchange.data(1, false, "ab");
            exchange.data(1, true, "cd");
            assertNull(exchange.bodies.get(1L));
            free(receiveAndOutBound(exchange.pipe, Http2Frame.rstStream(1, new byte[4])));
            assertEquals(Boolean.valueOf(!server), exchange.completedOnReset.get(1L));
            if (!server) {
                assertEquals(0, exchange.closed.get(1L).get(), "complete response discarded by NO_ERROR");
                exchange.paused = false;
                TestReceiveEvent.publish(exchange.consumers.get(1L));
                assertEquals("abcd", exchange.bodies.get(1L), exchange.errors());
            } else {
                exchange.paused = false;
                assertNull(exchange.bodies.get(1L));
            }

            assertEquals(1, exchange.created.get(1L).get());
            assertEquals(1, exchange.closed.get(1L).get());
            assertFalse(exchange.control.contains(PartitionKey.newKey(1)));
            exchange.assertHealthy();

            exchange.smallExchange(3);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientGoawayKeepsExistingClientInitiatedPartitions() throws Throwable {
        this.goawayKeepsAcceptedStream(true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverGoawayKeepsItsAcceptedClientStream() throws Throwable {
        this.goawayKeepsAcceptedStream(false);
    }

    private void goawayKeepsAcceptedStream(boolean clientGoaway) throws Throwable {
        for (boolean streamLocalManager : new boolean[] { false, true }) {
            try (Exchange exchange = new Exchange(streamLocalManager)) {
                exchange.begin(1, false);
                exchange.data(1, false, "ab");
                long last = clientGoaway ? 0 : 1;
                if (server == clientGoaway) {
                    free(receiveAndOutBound(exchange.pipe, Http2Frame.goaway(java.nio.ByteBuffer.allocate(8).putInt((int) last).putInt(0).array())));
                } else {
                    exchange.pipe.channel().fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, last, 0, new byte[0]));
                    exchange.pipe.channel().flush().get();
                    free(receiveAndOutBound(exchange.pipe));
                }

                assertEquals(0, exchange.closed.get(1L).get(), "GOAWAY closed the accepted opposite-direction stream");
                assertTrue(exchange.control.contains(PartitionKey.newKey(1)));

                exchange.data(1, true, "cd");
                assertEquals("abcd", exchange.bodies.get(1L), exchange.errors());
                exchange.consumers.get(1L).sendData(new DefaultLastHttpContent(ascii("done"))).get();
                free(receiveAndOutBound(exchange.pipe));

                assertTrue(waitUntil(() -> !exchange.control.contains(PartitionKey.newKey(1)), 1000));
                assertEquals(1, exchange.created.get(1L).get());
                assertEquals(1, exchange.closed.get(1L).get());
                exchange.assertHealthy();
            }
        }
    }

    private final class Exchange implements AutoCloseable {
        final NetManager               manager          = new NetManager();
        final HpackEncoder             peer             = new HpackEncoder(4096);
        final Map<Long, ProtoContext>  consumers        = new ConcurrentHashMap<>();
        final Map<Long, AtomicInteger> created          = new ConcurrentHashMap<>();
        final Map<Long, AtomicInteger> closed           = new ConcurrentHashMap<>();
        final Map<Long, String>        bodies           = new ConcurrentHashMap<>();
        final Map<Long, Boolean>       completedOnReset = new ConcurrentHashMap<>();
        final VirtualPipe              pipe;
        ProtoPartitionControl control;
        volatile boolean paused;
        volatile boolean holdUpstream;
        ProtoContext upstream;

        private Exchange() throws Throwable {
            this(false);
        }

        private Exchange(boolean streamLocalManager) throws Throwable {
            this(streamLocalManager, false);
        }

        private Exchange(boolean streamLocalManager, boolean delayPartitions) throws Throwable {
            this.holdUpstream = delayPartitions;
            ProtoConfig config = new ProtoConfig();
            if (oneSlot || delayPartitions) {
                config.setRcvSlotSize(1);
                config.setSndSlotSize(1);
            }
            ProtoInitializer leaf = ctx -> {
                if (server) {
                    ctx.addLastDecoder("aggregate", config, new HttpRequestAggregator(1024));
                } else {
                    ctx.addLastDecoder("aggregate", config, new HttpResponseAggregator(1024));
                }
                if (streamLocalManager) {
                    ctx.addLast("stream-lifecycle", config, new Http2ObjectStreamManager(this.control, new Http2ObjectPartitionPolicy()));
                }
                ctx.addLastDecoder("consumer", config, new ProtoHandler<HttpObject, HttpObject>() {
                    private long stream;

                    @Override
                    public void onInit(String name, int size, ProtoContext context) {
                        this.stream = Long.parseLong(PartitionKey.findKey(context).getKey());
                        consumers.put(this.stream, context);
                        created.computeIfAbsent(this.stream, ignored -> new AtomicInteger()).incrementAndGet();
                        closed.computeIfAbsent(this.stream, ignored -> new AtomicInteger());
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                        while (!paused && src.hasMore()) {
                            HttpObject object = src.takeMessage();
                            try {
                                assertFalse(object.isBad(), "aggregated message is bad");
                                assertTrue(object instanceof FullHttpRequest || object instanceof FullHttpResponse);
                                assertNull(bodies.put(this.stream, utf8(((HttpContent) object).content())), "duplicate message");
                            } finally {
                                object.release();
                            }
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public void onClose(ProtoContext context) {
                        closed.get(this.stream).incrementAndGet();
                    }
                });
            };
            ProtoInitializer initializer = ctx -> {
                ctx.addLast("http2", delayPartitions ? ProtoConfig.DEFAULT : config, new Http2ObjectDuplex(server));
                if (delayPartitions) {
                    ctx.addLastDecoder("hold-decoded", ProtoConfig.DEFAULT, new ProtoHandler<HttpObject, HttpObject>() {
                        @Override
                        public void onInit(String name, int size, ProtoContext context) {
                            upstream = context;
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                            while (!holdUpstream && src.hasMore() && dst.hasSlot()) {
                                HttpObject message = src.takeMessage();
                                holdUpstream = message.streamId() == 1 && (message instanceof LastHttpContent || message instanceof Http2StreamEnd);
                                assertTrue(dst.offerMessage(message));
                            }
                            return ProtoStatus.Next;
                        }
                    });
                }
                ProtoHelper.typed(HttpObject.class, HttpObject.class).nextPartition("streams", config, new Http2ObjectPartitionSelector(), parts -> {
                    this.control = parts.control();
                    Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
                    parts.policy(policy).byDefault(controlCtx -> {
                        if (!streamLocalManager) {
                            controlCtx.addLast("lifecycle", new Http2ObjectStreamManager(this.control, policy) {
                                @Override
                                public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
                                    if (event.getData() instanceof Http2ResetEvent reset) {
                                        completedOnReset.put(reset.streamId(), reset.isResponseComplete());
                                    }
                                    return super.onEvent(context, event, isRcv);
                                }
                            });
                        }
                    }).byInitializer(partCtx -> {
                        if (nested) {
                            partCtx.addLast("nested", config, ProtoHelper.<HttpObject, HttpObject>typedRoutingAsDefault("leaf", leaf).build());
                        } else {
                            leaf.config(partCtx);
                        }
                    });
                }).build().config(ctx);
            };
            this.pipe = openVirtualPipe(this.manager, initializer, server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            free(receiveAndOutBound(this.pipe, Http2Frame.settings(0, new byte[0])));
            free(receiveAndOutBound(this.pipe, Http2Frame.settingsAck()));
            this.assertHealthy();
        }

        private void begin(long stream) throws Exception {
            this.begin(stream, true);
        }

        private void begin(long stream, boolean endLocal) throws Exception {
            if (!server) {
                HttpRequest request;
                if (endLocal) {
                    DefaultFullHttpRequest full = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/", ByteBuf.EMPTY);
                    full.setHeader("host", "example.test");
                    request = full;
                } else {
                    request = new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/");
                }
                request.scheme("https").streamId(stream);
                this.pipe.channel().sendData(request).get();
                if (!endLocal) {
                    this.sendOpenHeaders(stream);
                }
                free(drainQueue(this.pipe.channelOutbound()));
            }
            this.receiveHeaders(stream);
            if (server) {
                HttpResponse response = endLocal ? new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK) : new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
                response.streamId(stream);
                this.pipe.channel().sendData(response).get();
                if (!endLocal) {
                    this.sendOpenHeaders(stream);
                }
                free(drainQueue(this.pipe.channelOutbound()));
            }
        }

        private void respond(long stream) throws Exception {
            var response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
            response.streamId(stream);
            this.pipe.channel().sendData(response).get();
        }

        private void receiveHeaders(long stream) throws Exception {
            HttpHeaders fields = server ? headers(":method", "POST", ":scheme", "https", ":authority", "example.test", ":path", "/", "content-length", "4") : headers(":status", "200", "content-length", "4");
            try {
                free(receiveAndOutBound(this.pipe, Http2Frame.headers(stream, Http2Flags.END_HEADERS, this.peer.encode(fields))));
            } finally {
                fields.release();
            }
        }

        private void sendOpenHeaders(long stream) throws Exception {
            DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
            fields.streamId(stream);
            fields.setHeader("content-length", "4");
            if (!server) {
                fields.setHeader("host", "example.test");
            }
            this.pipe.channel().sendData(fields).get();
        }

        private void data(long stream, boolean end, String body) {
            free(receiveAndOutBound(this.pipe, Http2Frame.data(stream, end ? Http2Flags.END_STREAM : 0, body.getBytes(java.nio.charset.StandardCharsets.US_ASCII))));
        }

        private void emptyExchange(boolean explicit) throws Exception {
            if (!server) {
                DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/", ByteBuf.EMPTY);
                request.scheme("https");
                request.setHeader("host", "example.test");
                if (explicit) {
                    request.streamId(1);
                }
                this.pipe.channel().sendData(request).get();
                free(drainQueue(this.pipe.channelOutbound()));
            }
            HttpHeaders fields = server ? headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/") : headers(":status", "200");
            try {
                free(receiveAndOutBound(this.pipe, Http2Frame.headers(1, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, this.peer.encode(fields))));
            } finally {
                fields.release();
            }
            if (server) {
                DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
                response.streamId(1);
                this.pipe.channel().sendData(response).get();
                free(drainQueue(this.pipe.channelOutbound()));
            }
        }

        private void smallExchange(long stream) throws Exception {
            this.begin(stream);
            this.data(stream, true, "next");

            assertEquals("next", this.bodies.get(stream), this.errors());
            this.assertHealthy();
        }

        private String errors() {
            return "inbound=" + this.pipe.channelInboundErrors() + ", outbound=" + this.pipe.channelOutboundErrors();
        }

        private void assertHealthy() {
            assertTrue(this.pipe.channelInboundErrors().isEmpty(), this.errors());
            assertTrue(this.pipe.channelOutboundErrors().isEmpty(), this.errors());
            assertFalse(this.pipe.channel().isClose());
        }

        @Override
        public void close() throws Exception {
            try {
                this.manager.shutdown();
            } finally {
                free(drainQueue(this.pipe.channelInbound()));
                free(drainQueue(this.pipe.channelOutbound()));
            }
        }
    }
}
