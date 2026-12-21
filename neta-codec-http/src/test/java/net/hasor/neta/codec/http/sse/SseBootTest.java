/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.sse;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class SseBootTest {
    @Test
    void rejectsDuplicateAndInvalidApplications() {
        assertThrows(IllegalArgumentException.class, () -> HttpBoot.server().onSse(c -> {
        }).onSse(c -> {
        }));
        assertThrows(IllegalArgumentException.class, () -> HttpBoot.client().onSse(0, c -> {
        }));
        assertThrows(NullPointerException.class, () -> HttpBoot.client().onSse(null));
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 3 })
    void withoutOnSseEventStreamsRemainOrdinaryHttp(int version) throws Exception {
        var server = configure(HttpBoot.server(), version).onHttp(ctx -> ctx.addLastDecoder("request", new HttpRequestAggregator())).build();
        var client = configure(HttpBoot.client(), version).onHttp(ctx -> ctx.addLastDecoder("response", new HttpResponseAggregator(1024))).build();

        var responses = new LinkedBlockingQueue<String>();
        try (var service = new NetManager(); var caller = new NetManager()) {
            service.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof FullHttpRequest request) {
                    try {
                        byte[] bytes = "data: hello\n\n".getBytes(US_ASCII);
                        var response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, ByteBuf.wrap(bytes));
                        response.setHeader(HttpHeaderNames.CONTENT_TYPE, request.getString(HttpHeaderNames.ACCEPT));
                        response.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(bytes.length));
                        ((NetChannel) payload.getSource()).sendData(response.streamId(request.streamId()));
                    } finally {
                        request.release();
                    }
                }
            });
            caller.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> {
                if (payload.getData() instanceof FullHttpResponse response) {
                    try {
                        responses.add(response.getString(HttpHeaderNames.CONTENT_TYPE));
                        responses.add(new String(response.content().asByteArray(), US_ASCII));
                    } finally {
                        response.release();
                    }
                }
            });

            var quic = QuicProvider.newConfig();
            quic.setTicketPolicy(QuicTicketPolicy.REJECT);
            var bind = new InetSocketAddress("127.0.0.1", 0);
            var listener = service.bind(bind, server, version == 3 ? quic : TcpProvider.newConfig());
            var connection = caller.connectSync(listener.getLocalAddr(), client, version == 3 ? QuicProvider.newConfig() : TcpProvider.newConfig());
            HttpVersion http = HttpBoot.whenProtocolReady(connection).get(5, TimeUnit.SECONDS);
            var channel = version == 3 ? ((QuicChannel) connection).newBidiStreamSync() : connection;

            var request = new DefaultFullHttpRequest(http, HttpMethod.GET, "/events");
            request.setHeader(HttpHeaderNames.HOST, "localhost");
            request.setHeader(HttpHeaderNames.ACCEPT, "text/event-stream");
            if (version > 1) {
                request.scheme("http");
            }
            channel.sendData(request.streamId(version == 2 ? 1 : 0)).get(5, TimeUnit.SECONDS);

            // 两侧都声明事件流，未启用 SSE 时仍收到完整的 HTTP 响应及原始正文。
            assertEquals("text/event-stream", responses.poll(5, TimeUnit.SECONDS));
            assertEquals("data: hello\n\n", responses.poll(5, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 3 })
    void firstEventPrecedesEndOfResponseAndNextStreamStartsClean(int version) throws Exception {
        var requests = new LinkedBlockingQueue<NetChannel>();
        var events = new LinkedBlockingQueue<SseEvent>();
        var server = configure(HttpBoot.server(), version).onSse(ctx -> {
            ctx.addLastDecoder("request", new HttpRequestAggregator());
        }).build();
        var client = configure(HttpBoot.client(), version).onSse(ctx -> {
        }).build();

        try (var service = new NetManager(); var caller = new NetManager()) {
            service.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, p -> {
                if (p.getData() instanceof FullHttpRequest request) {
                    requests.add((NetChannel) p.getSource());
                    request.release();
                }
            });
            caller.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, p -> {
                if (p.getData() instanceof SseEvent event) {
                    events.add(event);
                }
            });

            var quic = QuicProvider.newConfig();
            quic.setTicketPolicy(QuicTicketPolicy.REJECT);
            var bind = new InetSocketAddress("127.0.0.1", 0);
            var listener = service.bind(bind, server, version == 3 ? quic : TcpProvider.newConfig());
            var connection = caller.connectSync(listener.getLocalAddr(), client, version == 3 ? QuicProvider.newConfig() : TcpProvider.newConfig());
            HttpVersion http = HttpBoot.whenProtocolReady(connection).get(5, TimeUnit.SECONDS);

            for (int i = 0; i < 2; i++) {
                var channel = version == 3 ? ((QuicChannel) connection).newBidiStreamSync() : connection;
                long id = version == 2 ? i * 2 + 1 : 0;
                var request = new DefaultFullHttpRequest(http, HttpMethod.GET, "/events");
                request.setHeader(HttpHeaderNames.HOST, "localhost");
                request.setHeader(HttpHeaderNames.ACCEPT, "application/json, Text/Event-Stream; q=0.8");
                if (version > 1) {
                    request.scheme("http");
                }
                channel.sendData(request.streamId(id)).get(5, TimeUnit.SECONDS);
                NetChannel peer = requests.poll(5, TimeUnit.SECONDS);
                assertNotNull(peer, "SSE request");

                // 先等待第一条到达，再发送第二条和结束标记，避免聚合整段响应也能通过。
                peer.sendData(new SseEvent("one").streamId(id)).get(5, TimeUnit.SECONDS);
                var first = events.poll(5, TimeUnit.SECONDS);
                assertNotNull(first, "first event");
                assertNull(first.getId());
                assertEquals("one", first.getData());
                long streamId = channel instanceof QuicStreamChannel stream ? stream.getStreamId() : id;
                assertEquals(streamId, first.streamId());
                peer.sendData(new SseEvent("42", "update", "two", 1500L).streamId(id)).get(5, TimeUnit.SECONDS);
                peer.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(id)).get(5, TimeUnit.SECONDS);
                var second = events.poll(5, TimeUnit.SECONDS);
                assertNotNull(second);
                assertEquals(streamId, second.streamId());
                assertEquals("42", second.getId());
                assertEquals("two", second.getData());
                assertEquals("update", second.getEvent());
                assertEquals(1500L, second.getRetry());
            }
        }
    }

    @Test
    void postHeadersAndChunksReachTheEventBranchBeforeTheRequestEnds() throws Exception {
        var parts = new LinkedBlockingQueue<String>();
        ProtoHandler<HttpObject, Object> observe = (ctx, src, dst) -> {
            while (src.hasMore()) {
                var part = src.peekMessage();
                if (part instanceof HttpRequest request) {
                    parts.add(request.method() + " " + request.uri());
                }
                if (part instanceof HttpHeaders headers && headers.containsHeader("X-Client")) {
                    parts.add(headers.getString("X-Client"));
                }
                if (part instanceof HttpContent content && content.content().readableBytes() > 0) {
                    parts.add(new String(content.content().asByteArray(), US_ASCII));
                }
                if (part instanceof LastHttpContent) {
                    parts.add("end");
                }
                src.skipMessage(1);
            }
            return ProtoStatus.Next;
        };
        var server = configure(HttpBoot.server(), 1).onHttp(ctx -> {
        }).onSse(ctx -> ctx.addLastDecoder("observe", observe)).build();
        try (var neta = new NetManager(); var peer = new Socket()) {
            var listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), server, TcpProvider.newConfig());
            peer.connect(listener.getLocalAddr(), 3000);
            var out = peer.getOutputStream();
            out.write(("POST /events HTTP/1.1\r\nHost: localhost\r\nX-Client: demo\r\n" + "Transfer-Encoding: chunked\r\nAccept: text/event-stream\r\n\r\n2\r\nab\r\n").getBytes(US_ASCII));
            out.flush();

            // 确认分支已收到首块，才提供剩余正文。
            assertEquals("POST /events", parts.poll(3, TimeUnit.SECONDS));
            assertEquals("demo", parts.poll(3, TimeUnit.SECONDS));
            assertEquals("ab", parts.poll(3, TimeUnit.SECONDS));
            out.write("2\r\ncd\r\n0\r\n\r\n".getBytes(US_ASCII));
            out.flush();
            assertEquals("cd", parts.poll(3, TimeUnit.SECONDS));
            assertEquals("end", parts.poll(3, TimeUnit.SECONDS));
        }
    }

    private static <T extends HttpBoot.Builder<T>> T configure(T boot, int version) {
        var slots = new ProtoConfig();
        slots.setRcvSlotSize(1);
        slots.setSndSlotSize(1);
        boot.queues(slots);
        return switch (version) {
            case 2 -> boot.http2(h -> h.streamQueues(slots));
            case 3 -> boot.http3();
            default -> boot.http1(h -> h.maxChunkSize(2));
        };
    }
}
