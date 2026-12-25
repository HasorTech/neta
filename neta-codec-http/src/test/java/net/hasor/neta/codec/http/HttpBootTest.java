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
import java.net.SocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.h2.Http2Context;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.h3.Http3Context;
import net.hasor.neta.codec.http.h3.Http3Settings;
import net.hasor.neta.codec.http.websocket.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class HttpBootTest {
    private static final ProtoInitializer HTTP = ctx -> ctx.addLastDecoder("request", new HttpRequestAggregator(4096));
    private static final ProtoInitializer WS   = ctx -> ctx.addLast("messages", new WebSocketMessageDuplex());

    @Test
    void namedWebSocketApplicationsRequireAnAgreedProtocol() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> HttpBoot.server().onWebSocket("chat", WS).onWebSocket("chat", WS));
        assertThrows(IllegalArgumentException.class, () -> HttpBoot.server().onWebSocket("bad name", WS).build());
        assertThrows(IllegalArgumentException.class, () -> HttpBoot.client().webSocket(ws -> ws.subProtocols("chat", "chat")));
        assertThrows(IllegalArgumentException.class, () -> HttpBoot.server().webSocket(ws -> ws.subProtocols("other")).onWebSocket("chat", WS).build());

        var server = HttpBoot.server().onWebSocket("chat", WS).build();
        String upgrade = "Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
        try (var manager = new NetManager()) {
            int port = manager.bind(new InetSocketAddress("127.0.0.1", 0), server, TcpProvider.newConfig()).getListenPort();
            assertEquals(400, status(port, upgrade));
            assertEquals(400, status(port, upgrade + "Sec-WebSocket-Protocol: CHAT\r\n"));
            assertEquals(101, status(port, upgrade + "Sec-WebSocket-Protocol: other\r\nSec-WebSocket-Protocol: chat\r\n"));
        }
    }

    @Test
    void authorizerCanOverridePreferenceOnlyWithAnOfferedAndConfiguredProtocol() throws Exception {
        var server = HttpBoot.server().webSocket(ws -> ws.subProtocols("chat", "mqtt").handshakeAuthorizer((ctx, request, reply) -> {
            var headers = new DefaultHttpHeaders();
            try {
                headers.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "mqtt");
                reply.accept(headers);
            } finally {
                headers.release();
            }
        })).onWebSocket("mqtt", WS).onWebSocket("chat", WS).build();
        try (var manager = new NetManager()) {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), server, TcpProvider.newConfig());
            var client = HttpBoot.client().onWebSocket("chat", WS).onWebSocket("mqtt", WS).build();
            var channel = manager.connectSync(listener.getLocalAddr(), client, TcpProvider.newConfig());
            var ready = new ArrayBlockingQueue<WebSocketHandshakeEvent>(1);
            channel.subscribeEvent(p -> {
                if (p.getEvent().getData() instanceof WebSocketHandshakeEvent event) {
                    ready.add(event);
                }
            });
            channel.sendData(WebSocketUtils.createHandshake(WebSocketVersion.V13, "ws://localhost/socket"));
            var event = ready.poll(5, TimeUnit.SECONDS);
            assertNotNull(event);
            assertEquals("mqtt", event.subProtocol());

            String upgrade = "Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
            assertEquals(400, status(listener.getListenPort(), upgrade + "Sec-WebSocket-Protocol: chat\r\n"));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 3 })
    void webSocketRoutesAreScopedToEachConnectionOrStream(int version) throws Exception {
        var received = new ArrayBlockingQueue<String>(6);
        var server = webSocketBoot(HttpBoot.server(), version).webSocket(ws -> ws.messageMode(true))//
                .onWebSocket("chat", capture("chat", received))//
                .onWebSocket("mqtt", capture("mqtt", received))//
                .onWebSocket(capture("default", received)).build();
        var client = webSocketBoot(HttpBoot.client(), version)//
                .webSocket(ws -> ws.messageMode(true).subProtocols("mqtt", "chat"))//
                .onWebSocket("mqtt", capture("client-mqtt", received))//
                .onWebSocket("chat", capture("client-chat", received))//
                .onWebSocket(capture("client-default", received)).build();

        try (var service = new NetManager(); var caller = new NetManager()) {
            var address = new InetSocketAddress("127.0.0.1", 0);
            var quic = QuicProvider.newConfig();
            quic.setTicketPolicy(QuicTicketPolicy.REJECT);
            var listener = service.bind(address, server, version == 3 ? quic : TcpProvider.newConfig());
            NetChannel connection = null;
            var sockets = new NetChannel[3];
            String[] protocols = { "chat", "mqtt", "default" };
            for (int i = 0; i < protocols.length; i++) {
                if (connection == null || version == 1) {
                    connection = caller.connectSync(listener.getLocalAddr(), client, version == 3 ? QuicProvider.newConfig() : TcpProvider.newConfig());
                    HttpBoot.whenProtocolReady(connection).get(5, TimeUnit.SECONDS);
                }
                var socket = version == 3 ? ((QuicChannel) connection).newBidiStreamSync() : connection;
                sockets[i] = socket;
                long id = 2L * i + 1;
                var ready = new ArrayBlockingQueue<WebSocketHandshakeEvent>(1);
                socket.subscribeEvent(p -> {
                    if (p.getEvent().getData() instanceof WebSocketHandshakeEvent event && (version != 2 || event.streamId() == id)) {
                        ready.add(event);
                    }
                });
                String uri = "ws://localhost/socket";
                FullHttpRequest request = switch (version) {
                    case 2 -> WebSocketUtils.createHttp2Handshake(WebSocketVersion.V13, uri);
                    case 3 -> WebSocketUtils.createHttp3Handshake(WebSocketVersion.V13, uri);
                    default -> WebSocketUtils.createHandshake(WebSocketVersion.V13, uri);
                };
                if (version == 2) {
                    request.streamId(id);
                }
                if (i > 0) {
                    request.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, i == 1 ? "mqtt" : "other");
                }
                socket.sendData(request);
                var event = ready.poll(5, TimeUnit.SECONDS);
                assertNotNull(event);
                assertEquals(i == 2 ? null : protocols[i], event.subProtocol());
            }

            // Send in reverse order after all handshakes to catch connection-wide route state.
            for (int i = protocols.length - 1; i >= 0; i--) {
                var message = WebSocketUtils.binaryMessage(ByteBuf.wrap(new byte[] { 42 }));
                if (version == 2) {
                    message.streamId(2L * i + 1);
                }
                sockets[i].sendData(message);
                assertEquals(protocols[i], received.poll(5, TimeUnit.SECONDS));
                assertEquals("client-" + protocols[i], received.poll(5, TimeUnit.SECONDS));
            }
        }
    }

    private static HttpBoot.Builder<?> webSocketBoot(HttpBoot.Builder<?> boot, int version) {
        return switch (version) {
            case 2 -> boot.http2();
            case 3 -> boot.http3();
            default -> boot.http1();
        };
    }

    private static ProtoInitializer capture(String name, ArrayBlockingQueue<String> received) {
        return ctx -> ctx.addLastDecoder("capture", (ProtoHandler<WebSocketMessage, Object>) (context, source, target) -> {
            while (source.hasMore()) {
                var message = source.takeMessage();
                received.add(name);
                if (name.startsWith("client-")) {
                    message.release();
                } else {
                    context.sendData(message);
                }
            }
            return ProtoStatus.Next;
        });
    }

    @Test
    void rejectsInvalidCombinations() {
        assertThrows(IllegalStateException.class, () -> HttpBoot.client().build());
        assertThrows(IllegalStateException.class, () -> HttpBoot.client().http1(h1 -> h1.h2c(true)).onWebSocket(WS).build());
        assertThrows(IllegalStateException.class, () -> HttpBoot.server().webSocket().onHttp(HTTP).build());
        assertThrows(IllegalArgumentException.class, () -> new Http1Settings().h2cMaxContentLength(0));
        assertThrows(IllegalArgumentException.class, () -> HttpBoot.server().onHttp(HTTP).onHttp(HTTP));
        assertThrows(IllegalArgumentException.class, () -> HttpBoot.server().http3(s -> s.enableConnectProtocol(false)).onWebSocket(WS).build());
        assertThrows(IllegalArgumentException.class, () -> HttpBoot.server().http3(new Http3Settings()).http3(new Http3Settings()));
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
    void sameInitializerSelectsHttp2OnTcpAndHttp3OnQuic() throws Exception {
        var server = HttpBoot.server().http2().http3().onHttp(HTTP).build();
        var client = HttpBoot.client().http2().http3().onHttp(ctx -> ctx.addLastDecoder("response", new HttpResponseAggregator(4096))).build();
        try (var manager = new NetManager()) {
            var address = new InetSocketAddress("127.0.0.1", 0);
            var config = QuicProvider.newConfig();
            config.setTicketPolicy(QuicTicketPolicy.REJECT);
            var tcp = manager.bind(address, server, TcpProvider.newConfig());
            var quic = manager.bind(address, server, config);

            var h2 = manager.connectSync(tcp.getLocalAddr(), client, TcpProvider.newConfig());
            var h3 = manager.connectSync(quic.getLocalAddr(), client, QuicProvider.newConfig());
            assertEquals(HttpVersion.HTTP_2_0, HttpBoot.whenProtocolReady(h2).get(5, TimeUnit.SECONDS));
            assertEquals(HttpVersion.HTTP_3_0, HttpBoot.whenProtocolReady(h3).get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void http3WebSocketOnlySwitchesItsOwnRequestStream() throws Exception {
        var settings = Http3Settings.defaultLocalSettings(true).maxFieldSectionSize(16384);
        var server = HttpBoot.server().http3(settings).compression().webSocket(ws -> ws.messageMode(true)).onHttp(HTTP).onWebSocket(ctx -> {
        }).build();
        settings.enableConnectProtocol(false);
        var client = HttpBoot.client().http3(h3 -> h3.qpackBlockedStreams(0)).compression(HttpBodyCoding.DEFLATE).webSocket(ws -> ws.messageMode(true))//
                .onHttp(ctx -> ctx.addLastDecoder("response", new HttpResponseAggregator(4096))).onWebSocket(ctx -> {
                }).build();

        try (var service = new NetManager(); var caller = new NetManager()) {
            service.subscribe(PlayLoad::isInbound, payload -> {
                var stream = (NetChannel) payload.getSource();
                if (payload.getData() instanceof WebSocketMessage message) {
                    stream.sendData(message);
                } else if (payload.getData() instanceof FullHttpRequest request) {
                    try {
                        var body = request.getString("accept-encoding").getBytes(StandardCharsets.US_ASCII);
                        var response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, ByteBuf.wrap(body));
                        stream.sendData(response.addHeader("content-length", Integer.toString(body.length)));
                    } finally {
                        request.release();
                    }
                }
            });
            var config = QuicProvider.newConfig();
            config.setTicketPolicy(QuicTicketPolicy.REJECT);
            var listener = service.bind(new InetSocketAddress("127.0.0.1", 0), server, config);
            var connection = (QuicChannel) caller.connectSync(listener.getLocalAddr(), client, QuicProvider.newConfig());
            assertEquals(HttpVersion.HTTP_3_0, HttpBoot.whenProtocolReady(connection).get(5, TimeUnit.SECONDS));
            var context = connection.findProtoContext(Http3Context.class);
            assertEquals(16384, context.maxFieldSectionSize());
            assertTrue(context.enableConnectProtocol());

            var socket = connection.newBidiStreamSync();
            var opened = new CountDownLatch(1);
            var closed = new CountDownLatch(1);
            var replies = new ArrayBlockingQueue<String>(2);
            socket.onClose(stream -> closed.countDown());
            socket.subscribeEvent(payload -> {
                if (payload.getEvent().getData() instanceof WebSocketHandshakeEvent) {
                    opened.countDown();
                }
            });
            socket.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof WebSocketMessage message) {
                    try {
                        replies.add(new String(message.content().asByteArray(), StandardCharsets.UTF_8));
                    } finally {
                        message.release();
                    }
                }
            });
            socket.sendData(WebSocketUtils.createHttp3Handshake(WebSocketVersion.V13, "ws://localhost/echo"));
            assertTrue(opened.await(5, TimeUnit.SECONDS));

            var http = connection.newBidiStreamSync();
            http.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof FullHttpResponse response) {
                    try {
                        replies.add(response.protocolVersion() + " " + response.status().code() + " " + response.getString("vary") + " " //
                                + new String(response.content().asByteArray(), StandardCharsets.US_ASCII));
                    } finally {
                        response.release();
                    }
                }
            });
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.GET, "/");
            request.scheme("http").setHeader(HttpHeaderNames.HOST, "localhost");
            http.sendData(request);
            assertEquals("HTTP/3.0 200 accept-encoding deflate", replies.poll(5, TimeUnit.SECONDS));

            socket.sendData(WebSocketUtils.textMessage(ByteBuf.wrap("ping".getBytes(StandardCharsets.UTF_8))));
            assertEquals("ping", replies.poll(5, TimeUnit.SECONDS));
            socket.sendData(WebSocketUtils.closeMessage(1000, null));
            assertTrue(closed.await(5, TimeUnit.SECONDS));
            assertFalse(connection.isClose());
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
    void reusedHttp2StreamsKeepTheSameStreamIdSeparateAcrossConnections() throws Exception {
        var peers = new ArrayBlockingQueue<SocketAddress>(2);
        ProtoHandler<HttpObject, Object> observe = (context, source, target) -> {
            while (source.hasMore()) {
                if (source.peekMessage() instanceof HttpRequest) {
                    peers.add(context.getChannel().getRemoteAddr());
                }
                source.skipMessage(1);
            }
            return ProtoStatus.Next;
        };
        var streams = HttpBoot.http2Streams(stream -> stream.addLastDecoder("observe", observe));
        ProtoInitializer server = ctx -> {
            ctx.nextDuplex("frames", new Http2FrameDuplex(true))//
                    .nextDuplex("objects", new Http2ObjectDuplex(true))//
                    .nextInitializer(streams);
        };
        var client = HttpBoot.client().http2().onHttp(ctx -> ctx.addLastDecoder("reply", new HttpResponseAggregator(4096))).build();

        try (var manager = new NetManager()) {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), server, TcpProvider.newConfig());
            // 第一条连接暂不回复，让两个连接的流 1 同时存活。
            for (int i = 0; i < 2; i++) {
                var channel = manager.connectSync(listener.getLocalAddr(), client, TcpProvider.newConfig());
                HttpBoot.whenProtocolReady(channel).get(5, TimeUnit.SECONDS);
                var request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/");
                request.scheme("http");
                request.setHeader(HttpHeaderNames.HOST, "localhost");
                channel.sendData(request.streamId(1)).get(5, TimeUnit.SECONDS);
                assertEquals(channel.getLocalAddr(), peers.poll(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void http1ClientResumesAfterApplicationBackpressure() throws Throwable {
        // 应用暂停在响应头，下一块数据已到达就绪节点。释放窗口后不再发送任何网络数据。
        var slots = new ProtoConfig();
        slots.setRcvSlotSize(1);
        var paused = new ArrayBlockingQueue<ProtoContext>(1);
        var writable = new AtomicBoolean();
        var received = new ArrayBlockingQueue<String>(2);
        var client = HttpBoot.client().queues(slots).onHttp(ctx -> {
            ctx.addLastDecoder("body", slots, (ProtoHandler<HttpObject, Object>) (context, source, target) -> {
                while (source.hasMore()) {
                    if (!writable.get()) {
                        paused.offer(context);
                        return ProtoStatus.Next;
                    }
                    HttpObject part = source.peekMessage();
                    if (part instanceof HttpResponse response) {
                        received.add(response.status().codeAsString());
                    } else if (part instanceof LastHttpContent last) {
                        received.add(last.content().getString(0, last.content().readableBytes(), StandardCharsets.US_ASCII));
                    }
                    source.skipMessage(1);
                }
                return ProtoStatus.Next;
            });
        }).build();

        try (var listener = new ServerSocket(); var manager = new NetManager()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);
            var channel = manager.connectSync(listener.getLocalSocketAddress(), client, TcpProvider.newConfig());
            try (Socket peer = listener.accept()) {
                var request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/");
                request.setHeader(HttpHeaderNames.HOST, "localhost");
                channel.sendData(request).get(5, TimeUnit.SECONDS);
                peer.getOutputStream().write("HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc".getBytes(StandardCharsets.US_ASCII));
                ProtoContext context = paused.poll(5, TimeUnit.SECONDS);
                assertNotNull(context);
                writable.set(true);
                context.fireEventRcv(AtomicBoolean.class, writable);
                assertEquals("200", received.poll(5, TimeUnit.SECONDS));
                assertEquals("abc", received.poll(5, TimeUnit.SECONDS));
            }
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
            var server = HttpBoot.server().compression().queues(slots).onHttp(HTTP);
            if (upgrade) {
                server.http1(h -> h.h2c(true)).http2(s -> s.maxConcurrentStreams(7));
            }
            var client = HttpBoot.client().compression(HttpBodyCoding.GZIP).http1(h -> h.h2c(true)).onHttp(ctx -> ctx.addLastDecoder("reply", new HttpResponseAggregator(4096))).build();
            try (NetManager manager = new NetManager()) {
                var received = new ArrayBlockingQueue<Long>(4);
                var replies = new ArrayBlockingQueue<String>(1);
                manager.subscribe(PlayLoad::isInbound, payload -> {
                    if (payload.getData() instanceof FullHttpRequest request) {
                        try {
                            received.add(request.streamId());
                            var response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, ByteBuf.wrap(new byte[] { 42 }));
                            response.setHeader(HttpHeaderNames.CONTENT_LENGTH, "1");
                            ((NetChannel) payload.getSource()).sendData(response.streamId(request.streamId()));
                        } finally {
                            request.release();
                        }
                    } else if (payload.getData() instanceof FullHttpResponse response) {
                        replies.add(response.getString("vary") + " " + response.content().getByte(0));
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
                assertEquals("accept-encoding 42", replies.poll(5, TimeUnit.SECONDS));
                assertTrue(received.isEmpty());
            }
        }
    }

    @Test
    void applicationCloseBypassesTheBinaryCodecAndOnlyEndsItsOwnHttp2Stream() throws Exception {
        var server = HttpBoot.server().http2().webSocket(ws -> ws.messageMode(true)).onWebSocket(ctx -> {
            ctx.addLast(new WebSocketMessageByteBufDuplex());
            ctx.addLastDecoder("close", (ProtoHandler<ByteBuf, Object>) (context, source, target) -> {
                while (source.hasMore()) {
                    source.takeMessage().release();
                    context.fireEventSnd(WebSocketCloseEvent.class, new WebSocketCloseEvent(1000, "done"));
                }
                return ProtoStatus.Next;
            });
        }).build();
        var client = HttpBoot.client().http2().webSocket(ws -> ws.messageMode(true)).onWebSocket(ctx -> {
        }).build();

        try (NetManager manager = new NetManager()) {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), server, TcpProvider.newConfig());
            var channel = manager.connectSync(listener.getLocalAddr(), client, TcpProvider.newConfig());
            HttpBoot.whenProtocolReady(channel).get(5, TimeUnit.SECONDS);
            var closed = new ArrayBlockingQueue<String>(2);
            for (long id : new long[] { 1, 3 }) {
                var opened = new CountDownLatch(1);
                channel.subscribeEvent(p -> {
                    if (p.getEvent().getData() instanceof WebSocketHandshakeEvent event && event.streamId() == id) {
                        opened.countDown();
                    } else if (p.getEvent().getData() instanceof WebSocketCloseEvent event && event.streamId() == id) {
                        closed.add(id + " " + event.statusCode() + " " + event.reason());
                    }
                });
                channel.sendData(WebSocketUtils.createHttp2Handshake(WebSocketVersion.V13, "ws://localhost/mqtt").streamId(id));
                assertTrue(opened.await(5, TimeUnit.SECONDS));
            }

            for (long id : new long[] { 3, 1 }) {
                channel.sendData(WebSocketUtils.binaryMessage(ByteBuf.wrap(new byte[] { 1 })).streamId(id));
                assertEquals(id + " 1000 done", closed.poll(5, TimeUnit.SECONDS));
                assertFalse(channel.isClose());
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
