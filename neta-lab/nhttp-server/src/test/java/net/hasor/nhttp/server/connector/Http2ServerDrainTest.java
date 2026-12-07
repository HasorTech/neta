/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.connector;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class Http2ServerDrainTest extends AbstractHttp2Test {
    private static final int GOAWAY      = 7;
    private static final int PING        = 6;
    private static final int HEADERS     = 1;
    private static final int END_HEADERS = 4;
    private static final int END_STREAM  = 1;
    private static final int ACK         = 1;

    @ParameterizedTest
    @ValueSource(ints = { 1, 16 })
    public void drainWaitsForFenceAndBothAcceptedResponses(int slots) throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> {
                ProtoConfig config = new ProtoConfig();
                config.setRcvSlotSize(slots);
                config.setSndSlotSize(slots);
                ctx.addLast("h2", config, new Http2ObjectDuplex(true));
            }, VrtSoConfig.asServer());

            try {
                free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
                request(pipe, 1);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                var drained = new Http2ServerDrain(pipe.channel(), deadline).begin();
                var repeated = new Http2ServerDrain(pipe.channel(), deadline).begin();
                assertSame(drained, repeated);
                waitForAnnouncement(pipe);
                List<Http2Frame> first = receiveAndOutBound(pipe);
                byte[] fence;
                try {
                    assertEquals(List.of(GOAWAY, PING), first.stream().map(Http2Frame::type).toList());
                    assertGoaway(first.get(0), Integer.MAX_VALUE);
                    Http2Frame ping = first.get(1);
                    assertFalse((ping.flags() & ACK) != 0);
                    fence = Arrays.copyOfRange(ping.payload(), ping.payloadOffset(), ping.payloadOffset() + ping.payloadLength());
                } finally {
                    free(first);
                }

                // The peer's next request was already in flight when the announcement crossed it.
                request(pipe, 3);
                assertFalse(drained.isDone());
                byte[] unrelated = fence.clone();
                unrelated[0] ^= 1;
                var metric = ByteBufAllocator.DEFAULT.metric();
                long activeBytes = metric.totalActiveBytes();
                long activeAllocations = metric.totalActiveAllocations();
                free(receiveAndOutBound(pipe, Http2Frame.ping(ACK, unrelated)));
                assertEquals(activeBytes, metric.totalActiveBytes(), "unmatched PING ACK must release its payload");
                assertEquals(activeAllocations, metric.totalActiveAllocations());
                assertFalse(drained.isDone());
                assertEquals(Integer.MAX_VALUE, pipe.channel().findProtoContext(Http2Context.class).localGoawayLastStreamId());

                HttpHeaders late = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/late");
                List<Http2Frame> second;
                try {
                    Http2Frame ack = Http2Frame.ping(ACK, fence);
                    Http2Frame afterAck = Http2Frame.headers(5, END_STREAM | END_HEADERS, encodeHeaders(late));
                    if (slots == 1) {
                        second = receiveAndOutBound(pipe, ack);
                        second.addAll(receiveAndOutBound(pipe, afterAck));
                    } else {
                        second = receiveAndOutBound(pipe, ack, afterAck);
                    }
                } finally {
                    late.release();
                }
                pipe.channel().flush().get(5, TimeUnit.SECONDS);
                second.addAll(drainQueue(pipe.channelOutbound()));
                List<HttpObject> rejected = drainQueue(pipe.channelInbound());
                try {
                    assertTrue(rejected.isEmpty(), "a later stream in the PING ACK batch crossed the final boundary");
                } finally {
                    free(rejected);
                }
                try {
                    assertEquals(1, second.size());
                    assertGoaway(second.get(0), 3);
                } finally {
                    free(second);
                }
                assertFalse(drained.isDone());

                respond(pipe, 1);
                assertFalse(drained.isDone());
                respond(pipe, 3);
                drained.get(5, TimeUnit.SECONDS);
                assertFalse(pipe.channel().isClose());

                pipe.channel().close().get(5, TimeUnit.SECONDS);
                List<Http2Frame> remaining = receiveAndOutBound(pipe);
                try {
                    assertTrue(remaining.isEmpty(), remaining.toString());
                } finally {
                    free(remaining);
                }
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }

    @Test
    public void existingFinalBoundaryIsReusedUntilTheApplicationReleasesItsRequest() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(true)), VrtSoConfig.asServer());
            free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
            List<HttpObject> published = requestObjects(pipe, 1);
            try {
                pipe.channel().fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, 1, Http2ErrorCode.NO_ERROR, null));
                pipe.channel().flush().get(5, TimeUnit.SECONDS);
                List<Http2Frame> first = receiveAndOutBound(pipe);
                try {
                    assertEquals(1, first.size());
                    assertGoaway(first.get(0), 1);
                } finally {
                    free(first);
                }

                var drained = new Http2ServerDrain(pipe.channel(), System.nanoTime() + TimeUnit.SECONDS.toNanos(15)).begin();
                assertFalse(drained.isDone());
                respond(pipe, 1);
                assertFalse(drained.isDone());
                free(published);
                published.clear();
                drained.get(5, TimeUnit.SECONDS);

                List<Http2Frame> remaining = receiveAndOutBound(pipe);
                try {
                    assertTrue(remaining.isEmpty(), remaining.toString());
                } finally {
                    free(remaining);
                }
            } finally {
                free(published);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void droppedShutdownPingReleasesItsPayload() throws Throwable {
        autoCloseNeta(manager -> {
            AtomicReference<ByteBuf> payload = new AtomicReference<>();
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> {
                ctx.addLastDecoder("drop-control-event", new ProtoHandler<Http2Frame, Http2Frame>() {
                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof Http2PingEvent ping) {
                            payload.set(ping.getData());
                            return false;
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Http2Frame> src, ProtoSndQueue<Http2Frame> dst) {
                        while (src.hasMore() && dst.hasSlot()) {
                            dst.offerMessage(src.takeMessage());
                        }
                        return ProtoStatus.Next;
                    }
                });
                ctx.addLast("h2", new Http2ObjectDuplex(true));
            }, VrtSoConfig.asServer());

            try {
                free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
                new Http2ServerDrain(pipe.channel(), System.nanoTime() + TimeUnit.SECONDS.toNanos(5)).begin();

                assertTrue(waitUntil(() -> payload.get() != null, 1000), "the drain must publish a PING event");
                assertTrue(waitUntil(() -> payload.get().refCnt() == 0, 1000), "the unencoded PING still owns its payload");
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelOutbound()));
                ByteBuf intercepted = payload.get();
                if (intercepted != null && intercepted.refCnt() != 0) {
                    intercepted.release();
                }
            }
        });
    }

    @Test
    public void explicitConnectionCloseAbortsAnUnfinishedDrain() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(true)), VrtSoConfig.asServer());
            free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
            var drained = new Http2ServerDrain(pipe.channel(), System.nanoTime() + TimeUnit.SECONDS.toNanos(15)).begin();
            try {
                waitForAnnouncement(pipe);
                assertFalse(drained.isDone());
                pipe.channel().close().get(5, TimeUnit.SECONDS);
                assertThrows(ExecutionException.class, () -> drained.get(5, TimeUnit.SECONDS));
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }

    @Test
    public void drainWaitsForConnectHandshakeAndAnOrdinaryStreamButNotTheEstablishedTunnel() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(true)), VrtSoConfig.asServer());
            try {
                free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
                HttpHeaders connect = headers(":method", "CONNECT", ":authority", "example.test:443");
                try {
                    free(receiveAndIntBound(pipe, Http2Frame.headers(1, END_HEADERS, encodeHeaders(connect))));
                } finally {
                    connect.release();
                }
                request(pipe, 3);

                var drained = new Http2ServerDrain(pipe.channel(), System.nanoTime() + TimeUnit.SECONDS.toNanos(15)).begin();
                waitForAnnouncement(pipe);
                List<Http2Frame> first = receiveAndOutBound(pipe);
                byte[] fence;
                try {
                    assertEquals(List.of(GOAWAY, PING), first.stream().map(Http2Frame::type).toList());
                    Http2Frame ping = first.get(1);
                    fence = Arrays.copyOfRange(ping.payload(), ping.payloadOffset(), ping.payloadOffset() + ping.payloadLength());
                } finally {
                    free(first);
                }
                free(receiveAndOutBound(pipe, Http2Frame.ping(ACK, fence)));

                respond(pipe, 3);
                assertFalse(drained.isDone(), "CONNECT opening handshake can still complete");
                List<Http2Frame> handshake = sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK).streamId(1), new DefaultLastHttpHeaders().streamId(1));
                try {
                    Http2Frame fields = findFrame(handshake, HEADERS);
                    assertNotNull(fields);
                    assertFalse((fields.flags() & END_STREAM) != 0);
                } finally {
                    free(handshake);
                }
                assertFalse(drained.isDone(), "staged handshake still owns its terminal object");
                Http2Context http2 = pipe.channel().findProtoContext(Http2Context.class);
                assertTrue(http2.streams().stream().anyMatch(stream -> stream.getStreamId() == 1 && stream.isConnectResponsePending()));

                free(sendAndOutBound(pipe, new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1)));

                drained.get(5, TimeUnit.SECONDS);
                assertTrue(http2.streams().stream().anyMatch(stream -> stream.getStreamId() == 1 && stream.isTunnelEstablished() && !stream.isConnectResponsePending()));
                pipe.channel().close().get(5, TimeUnit.SECONDS);
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }

    @Override
    protected VirtualPipe openVirtualPipe(NetManager manager, ProtoInitializer initializer, VrtSoConfig config) throws Throwable {
        return super.openVirtualPipe(manager, context -> {
            initializer.config(context);
            context.addLastDecoder("server-input-end", new HttpInputCloseHandler());
        }, config);
    }

    private static void waitForAnnouncement(VirtualPipe pipe) throws Exception {
        assertTrue(waitUntil(() -> {
            pipe.channel().flush();
            return pipe.channelOutbound().size() >= 2;
        }, 5000));
        pipe.channel().flush().get(5, TimeUnit.SECONDS);
    }

    private void request(VirtualPipe pipe, int stream) {
        List<HttpObject> request = requestObjects(pipe, stream);
        try {
            assertTrue(request.stream().anyMatch(item -> item.streamId() == stream));
        } finally {
            free(request);
        }
    }

    private List<HttpObject> requestObjects(VirtualPipe pipe, int stream) {
        HttpHeaders headers = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/");
        try {
            return receiveAndIntBound(pipe, Http2Frame.headers(stream, END_STREAM | END_HEADERS, encodeHeaders(headers)));
        } finally {
            headers.release();
        }
    }

    private void respond(VirtualPipe pipe, int stream) throws Throwable {
        var response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ByteBuf.EMPTY);
        response.streamId(stream);
        List<Http2Frame> frames = sendAndOutBound(pipe, response);
        try {
            assertTrue(frames.stream().anyMatch(frame -> frame.streamId() == stream && (frame.flags() & END_STREAM) != 0));
        } finally {
            free(frames);
        }
    }

    private static void assertGoaway(Http2Frame frame, int stream) {
        assertEquals(GOAWAY, frame.type());
        assertEquals(0, frame.streamId());
        assertEquals(stream, readHttp2Int31(frame.payload(), frame.payloadOffset()));
        assertEquals(Http2ErrorCode.NO_ERROR, readHttp2UnsignedInt(frame.payload(), frame.payloadOffset() + 4));
    }
}
