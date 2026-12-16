/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.h2.Http2Context;
import net.hasor.neta.codec.http.websocket.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class HttpBootTest {
    private static final ProtoInitializer HTTP = ctx -> ctx.addLastDecoder("request", new HttpRequestAggregator(4096));
    private static final ProtoInitializer WS   = ctx -> ctx.addLast("messages", new WebSocketMessageDuplex());

    @Test
    void rejectsInvalidCombinations() {
        assertThrows(IllegalStateException.class, () -> HttpBoot.client().build());
        assertThrows(IllegalStateException.class, () -> HttpBoot.client().http1(h1 -> h1.h2c(true)).onWebSocket(WS).build());
        assertThrows(IllegalStateException.class, () -> HttpBoot.server().webSocket().onHttp(HTTP).build());
        assertThrows(IllegalArgumentException.class, () -> new Http1Settings().h2cMaxContentLength(0));
        assertThrows(IllegalArgumentException.class, () -> HttpBoot.server().onHttp(HTTP).onHttp(HTTP));
        assertThrows(IllegalArgumentException.class, () -> HttpBoot.server().http2(s -> s.enableConnectProtocol(false)).webSocket().onWebSocket(WS).build());
        assertThrows(IllegalArgumentException.class, () -> HttpBoot.client().onWebSocket(WS).webSocket(s -> s.handshakeAuthorizer((scope, req, reply) -> reply.accept())).build());
    }

    @Test
    void policyRejectsBeforeContinueAndKeepsOrdinaryRequestsSeparate() throws Exception {
        AtomicInteger checks = new AtomicInteger();
        var server = HttpBoot.server().http1(s -> s.h2c(true).h2cMaxContentLength(4096).h2cUpgradePolicy((ctx, request, headers) -> {
            checks.incrementAndGet();
            return HttpStatus.FORBIDDEN;
        })).onHttp(HTTP).build();
        try (NetManager manager = new NetManager()) {
            int port = manager.bind(new InetSocketAddress("127.0.0.1", 0), server, TcpProvider.newConfig()).getListenPort();
            assertEquals(403, status(port, "Connection: Upgrade, HTTP2-Settings\r\nUpgrade: h2c\r\nHTTP2-Settings: AAIAAAAA\r\nExpect: 100-continue\r\nContent-Length: 10\r\n"));
            assertEquals(1, checks.get());
        }
    }

    @Test
    void bothSettingsOverloadsApplyToEachHandshake() throws Exception {
        AtomicInteger configured = new AtomicInteger();
        var direct = HttpBoot.server().webSocket(WebSocketSettings.of(WebSocketVersion.V13).handshakeAuthorizer((scope, request, reply) -> reply.reject(HttpStatus.FORBIDDEN))).onWebSocket(WS).build();
        var options = HttpBoot.server().onWebSocket(WS).webSocket(settings -> {
            configured.incrementAndGet();
            settings.handshakeAuthorizer((scope, request, reply) -> reply.reject(HttpStatus.FORBIDDEN));
        }).build();
        String headers = "Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
        try (NetManager manager = new NetManager()) {
            for (var pipeline : new ProtoInitializer[] { direct, options }) {
                int port = manager.bind(new InetSocketAddress("127.0.0.1", 0), pipeline, TcpProvider.newConfig()).getListenPort();
                assertEquals(403, status(port, headers));
                assertEquals(403, status(port, headers));
                assertEquals(404, status(port, ""));
            }
        }
        assertEquals(1, configured.get());
    }

    private static int status(int port, String headers) throws Exception {
        try (Socket socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(4000);
            String head = "GET / HTTP/1.1\r\nHost: localhost\r\n" + headers + "\r\n";
            socket.getOutputStream().write(head.getBytes(StandardCharsets.US_ASCII));
            var reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
            return Integer.parseInt(reader.readLine().split(" ")[1]);
        }
    }

    @Test
    void directHttp2NegotiatesBeforeTheFirstApplicationWrite() throws Exception {
        var server = HttpBoot.server().http1(new Http1Settings().h2c(true)).http2().onHttp(HTTP).build();
        var client = HttpBoot.client().http2().onHttp(ctx -> ctx.addLastDecoder("reply", new HttpResponseAggregator(4096))).build();
        try (NetManager manager = new NetManager()) {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), server, TcpProvider.newConfig());
            var channel = manager.connectSync(new InetSocketAddress("127.0.0.1", listener.getListenPort()), client, TcpProvider.newConfig());

            assertEquals(HttpVersion.HTTP_2_0, HttpBoot.whenProtocolReady(channel).get(5, TimeUnit.SECONDS));
            assertTrue(channel.findProtoContext(Http2Context.class).whenPeerSettingsReceived().isDone());
        }
    }

    @Test
    void h2cFallbackWaitsForFinalResponseBodyAfterEarlyHints() throws Exception {
        // 单槽位让状态行、头和正文分次通过升级节点。
        var slots = new ProtoConfig();
        slots.setRcvSlotSize(1);
        var received = new ArrayBlockingQueue<String>(8);
        var client = HttpBoot.client().queues(slots).http1(h -> h.h2c(true)).onHttp(ctx -> {
            ctx.addLastDecoder("observe", (ProtoHandler<HttpObject, Object>) (context, src, dst) -> {
                while (src.hasMore()) {
                    HttpObject part = src.peekMessage();
                    if (part instanceof HttpResponse response) {
                        received.add(response.status().codeAsString());
                    } else if (part instanceof LastHttpContent last) {
                        ByteBuf body = last.content();
                        received.add(body.readableBytes() == 0 ? "end" : body.getString(0, body.readableBytes(), StandardCharsets.US_ASCII));
                    }
                    src.skipMessage(1);
                }
                return ProtoStatus.Next;
            });
        }).build();

        try (var listener = new ServerSocket(); var manager = new NetManager()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);
            var channel = manager.connectSync(listener.getLocalSocketAddress(), client, TcpProvider.newConfig());
            var ready = HttpBoot.whenProtocolReady(channel);
            try (Socket peer = listener.accept()) {
                var request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/");
                request.setHeader(HttpHeaderNames.HOST, "localhost");
                channel.sendData(request).get(5, TimeUnit.SECONDS);

                peer.setSoTimeout(5000);
                var reader = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.US_ASCII));
                assertEquals("GET / HTTP/1.1", reader.readLine());
                boolean upgrade = false;
                for (String line = reader.readLine(); StringUtils.isNotEmpty(line); line = reader.readLine()) {
                    upgrade |= StringUtils.equalsIgnoreCase("Upgrade: h2c", line);
                }
                assertTrue(upgrade);

                // 临时响应已交付，最终响应只收到头，仍不能放行下一个请求。
                String headers = "HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n";
                peer.getOutputStream().write(headers.getBytes(StandardCharsets.US_ASCII));
                assertEquals("103", received.poll(5, TimeUnit.SECONDS));
                assertEquals("end", received.poll(5, TimeUnit.SECONDS));
                assertEquals("200", received.poll(5, TimeUnit.SECONDS));
                assertFalse(ready.isDone());

                // 正文交付后才能确定回退到 HTTP/1.1。
                peer.getOutputStream().write('X');
                assertEquals(HttpVersion.HTTP_1_1, ready.get(5, TimeUnit.SECONDS));
                assertEquals("X", received.poll(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void upgradeAndFallbackDeliverTheOriginalRequestOnce() throws Exception {
        for (boolean upgrade : new boolean[] { true, false }) {
            var slots = new ProtoConfig();
            slots.setRcvSlotSize(1);
            var server = HttpBoot.server().queues(slots).onHttp(HTTP);
            if (upgrade) {
                server.http1(h -> h.h2c(true)).http2(s -> s.maxConcurrentStreams(7));
            }
            var client = HttpBoot.client().http1(h -> h.h2c(true)).onHttp(ctx -> ctx.addLastDecoder("reply", new HttpResponseAggregator(4096))).build();
            try (NetManager manager = new NetManager()) {
                var received = new ArrayBlockingQueue<Long>(4);
                manager.subscribe(PlayLoad::isInbound, payload -> {
                    if (payload.getData() instanceof FullHttpRequest request) {
                        try {
                            received.add(request.streamId());
                            var response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK);
                            response.setHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
                            ((NetChannel) payload.getSource()).sendData(response.streamId(request.streamId()));
                        } finally {
                            request.release();
                        }
                    } else if (payload.getData() instanceof FullHttpResponse response) {
                        received.add(response.streamId());
                        response.release();
                    }
                });
                var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), server.build(), TcpProvider.newConfig());
                var channel = manager.connectSync(new InetSocketAddress("127.0.0.1", listener.getListenPort()), client, TcpProvider.newConfig());
                assertTrue(HttpBoot.whenProtocolReady(channel).cancel());
                var ready = HttpBoot.whenProtocolReady(channel);
                assertFalse(ready.isDone());
                var request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/");
                request.setHeader(HttpHeaderNames.HOST, "localhost");
                channel.sendData(request);
                assertEquals(upgrade ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, ready.get(5, TimeUnit.SECONDS));
                if (upgrade) {
                    Http2Context h2 = channel.findProtoContext(Http2Context.class);
                    assertTrue(h2.whenPeerSettingsReceived().isDone());
                    assertTrue(h2.isExtendedConnectEnabled());
                    assertEquals(7, h2.maxConcurrentStreams());
                }
                Long first = received.poll(5, TimeUnit.SECONDS);
                assertNotNull(first);
                if (upgrade) {
                    assertEquals(1L, first);
                }
                assertEquals(first, received.poll(5, TimeUnit.SECONDS));
                assertTrue(received.isEmpty());
            }
        }
    }

    @Test
    void asyncUpgradeSharesOnlyTheCurrentStreamAndActivatesWithoutAnotherRead() throws Exception {
        var pending = new ArrayBlockingQueue<WebSocketHandshakeCallback>(2);
        var opened = new ArrayBlockingQueue<String>(2);
        var slots = new ProtoConfig();
        slots.setRcvSlotSize(1);
        var server = HttpBoot.server().http2(h2 -> h2.streamQueues(slots)).webSocket(ws -> {
            ws.messageMode(true).aggregateFragments(true).maxPayloadChunkLength(2).maxMessagePayloadLength(32);
            ws.handshakeAuthorizer((scope, request, callback) -> {
                scope.context(String.class, request.requestPath());
                pending.add(callback);
            });
        }).onWebSocket(app -> app.addLastDecoder("ready", new ProtoHandler<WebSocketMessage, Object>() {
            @Override
            public void onActive(ProtoContext context) {
                opened.add(context.context(String.class));
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketMessage> input, ProtoSndQueue<Object> output) {
                while (input.hasMore()) {
                    WebSocketMessage message = input.takeMessage();
                    try {
                        opened.add(new String(message.content().asByteArray(), StandardCharsets.UTF_8));
                    } finally {
                        message.release();
                    }
                }
                return ProtoStatus.Next;
            }
        })).build();
        var client = HttpBoot.client().http2().webSocket(ws -> ws.messageMode(true).maxFramePayloadLength(3)).onWebSocket(ctx -> {
        }).build();
        try (NetManager manager = new NetManager()) {
            int port = manager.bind(new InetSocketAddress("127.0.0.1", 0), server, TcpProvider.newConfig()).getListenPort();
            NetChannel channel = manager.connectSync(new InetSocketAddress("127.0.0.1", port), client, TcpProvider.newConfig());
            HttpBoot.whenProtocolReady(channel).get(5, TimeUnit.SECONDS);
            var ready = new CountDownLatch(1);
            channel.subscribeEvent(data -> data.getEvent().getData() instanceof WebSocketHandshakeEvent, data -> ready.countDown());
            channel.sendData(WebSocketUtils.createHttp2Handshake(WebSocketVersion.V13, "ws://localhost/first").streamId(1));
            var first = pending.poll(4, TimeUnit.SECONDS);
            assertNotNull(first);
            channel.sendData(WebSocketUtils.createHttp2Handshake(WebSocketVersion.V13, "ws://localhost/second").streamId(3));
            var second = pending.poll(4, TimeUnit.SECONDS);
            assertNotNull(second);
            second.accept();
            second.reject();
            assertEquals("/second", opened.poll(4, TimeUnit.SECONDS));
            assertTrue(ready.await(4, TimeUnit.SECONDS));
            channel.sendData(WebSocketUtils.textMessage(ByteBuf.wrap("abcdef".getBytes(StandardCharsets.UTF_8))).streamId(3));
            assertEquals("abcdef", opened.poll(4, TimeUnit.SECONDS));
            first.accept();
            assertEquals("/first", opened.poll(4, TimeUnit.SECONDS));
        }
    }

    @Test
    void http1WorkerCanAcceptBeforeAuthorizerReturns() throws Exception {
        var slots = new ProtoConfig();
        slots.setRcvSlotSize(1);
        var server = HttpBoot.server().queues(slots).webSocket(ws -> ws.handshakeAuthorizer((scope, request, reply) -> {
            Thread worker = new Thread(reply::accept);
            worker.start();
            worker.join(2000);
            if (worker.isAlive()) {
                throw new IllegalStateException("worker blocked on handshake");
            }
        })).onWebSocket(WS).build();
        try (NetManager manager = new NetManager()) {
            int port = manager.bind(new InetSocketAddress("127.0.0.1", 0), server, TcpProvider.newConfig()).getListenPort();
            assertEquals(101, status(port, "Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"));
        }
    }
}
