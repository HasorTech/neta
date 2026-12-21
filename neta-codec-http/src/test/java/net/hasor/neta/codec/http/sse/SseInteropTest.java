/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.sse;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import com.sun.net.httpserver.HttpServer;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslCertConfig;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.Response;
import okhttp3.sse.EventSource;
import okhttp3.sse.EventSourceListener;
import okhttp3.sse.EventSources;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.qpack.Decoder;
import tech.kwik.qpack.Encoder;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class SseInteropTest {
    private static final InetSocketAddress LOOPBACK = new InetSocketAddress("127.0.0.1", 0);

    private static ProtoInitializer server(NetManager neta, HttpBoot.HttpServerBuilder builder) {
        neta.subscribe(PlayLoad::isInbound, p -> {
            if (p.getData() instanceof FullHttpRequest request) {
                var channel = (NetChannel) p.getSource();
                long id = request.streamId();
                request.release();
                channel.sendData(SseEvent.comment("ping").streamId(id));
                channel.sendData(new SseEvent("42", "update", "a\n二", null).streamId(id));
                channel.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(id));
            }
        });
        return builder.onSse(ctx -> ctx.addLastDecoder("request", new HttpRequestAggregator())).build();
    }

    @ParameterizedTest
    @EnumSource(value = Protocol.class, names = { "HTTP_1_1", "H2_PRIOR_KNOWLEDGE" })
    void okHttpParsesTheStream(Protocol protocol) throws Exception {
        var client = new OkHttpClient.Builder().protocols(List.of(protocol)).build();
        try (var neta = new NetManager()) {
            var builder = protocol == Protocol.HTTP_1_1 ? HttpBoot.server().http1() : HttpBoot.server().http2();
            var listener = neta.bind(LOOPBACK, server(neta, builder), TcpProvider.newConfig());
            var request = new Request.Builder().url("http://127.0.0.1:" + listener.getListenPort() + "/events").header("Accept", "text/event-stream").build();
            var events = new LinkedBlockingQueue<String>();
            var closed = new CompletableFuture<Void>();
            EventSources.createFactory(client).newEventSource(request, new EventSourceListener() {
                @Override
                public void onEvent(EventSource source, String id, String type, String data) {
                    events.add(id + "/" + type + "/" + data);
                }

                @Override
                public void onClosed(EventSource source) {
                    closed.complete(null);
                }

                @Override
                public void onFailure(EventSource source, Throwable error, Response response) {
                    closed.completeExceptionally(new AssertionError(String.valueOf(response), error));
                }
            });
            closed.get(6, TimeUnit.SECONDS);
            assertEquals(List.of("42/update/a\n二"), List.copyOf(events));
        } finally {
            client.dispatcher().cancelAll();
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
        }
    }

    @Test
    void kwikReadsHttp3HeadersAndEventBytes() throws Exception {
        var tls = new SslCertConfig();
        InteropTls.loadServerIdentity(tls);
        tls.setAppProtocol(new String[] { "h3" });
        var quic = QuicProvider.newConfig();
        quic.setTicketPolicy(QuicTicketPolicy.REJECT);
        quic.setSslConfig(tls);
        var trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("server", tls.getCertChainDirect()[0]);

        try (var neta = new NetManager()) {
            var listener = neta.bind(LOOPBACK, server(neta, HttpBoot.server().http3()), quic);
            var peer = QuicClientConnection.newBuilder().host("localhost").preferIPv4().port(listener.getListenPort()).applicationProtocol("h3").customTrustStore(trust).maxOpenPeerInitiatedUnidirectionalStreams(5).build();
            try {
                peer.connect();
                var control = peer.createStream(false).getOutputStream();
                control.write(new byte[] { 0, 4, 0 }); // HTTP/3 control stream, empty SETTINGS.
                control.flush();

                var stream = peer.createStream(true);
                var fields = Encoder.newBuilder().build().compressHeaders(List.of(Map.entry(":method", "GET"), Map.entry(":scheme", "https"), Map.entry(":authority", "localhost"), Map.entry(":path", "/events"), Map.entry("accept", "text/event-stream")));
                fields.flip();
                byte[] request = new byte[fields.remaining()];
                fields.get(request);
                assertTrue(request.length < 64);
                try (var out = stream.getOutputStream()) {
                    out.write(1); // HEADERS
                    out.write(request.length);
                    out.write(request);
                }

                var input = stream.getInputStream();
                assertEquals(1, input.read());
                var headers = Decoder.newBuilder().build().decodeStream(new ByteArrayInputStream(payload(input)));
                assertTrue(headers.contains(Map.entry(":status", "200")));
                assertTrue(headers.contains(Map.entry("content-type", "text/event-stream")));
                var body = new ByteArrayOutputStream();
                for (int frame; (frame = input.read()) != -1; ) {
                    assertEquals(0, frame, "DATA");
                    body.writeBytes(payload(input));
                }
                assertEquals(": ping\n\nid: 42\nevent: update\ndata: a\ndata: 二\n\n", body.toString(UTF_8));
            } finally {
                peer.close();
            }
        }
    }

    private static byte[] payload(InputStream in) throws IOException {
        int prefix = in.read();
        assertTrue(prefix >= 0 && prefix < 128);
        int size = prefix < 64 ? prefix : (prefix & 63) * 256 + in.read();
        byte[] bytes = in.readNBytes(size);
        assertEquals(size, bytes.length);
        return bytes;
    }

    @ParameterizedTest
    @CsvSource({ "'*/*',, false", "'text/event-stream',, true", "'text/event-stream;q=0', '*/*', false", "'text/plain;x=\"a,text/event-stream,b\"',, false", "'application/json, text/event-stream;q=0.2',, false", "'text/event-stream;q=0.2', 'application/json;q=0.8', false", "'application/json;q=0.2', 'Text/Event-Stream;q=0.8', true", "'application/json', 'text/event-stream', true" })
    void negotiatesEventStreamAlongsideHttpAndWebSocket(String first, String second, boolean eventExpected) throws Exception {
        var eventPaths = new LinkedBlockingQueue<String>();
        ProtoHandler<FullHttpRequest, FullHttpRequest> observe = (ctx, input, output) -> {
            while (input.hasMore() && output.hasSlot()) {
                eventPaths.add(input.peekMessage().uri());
                output.offerMessage(input.takeMessage());
            }
            return ProtoStatus.Next;
        };
        var app = HttpBoot.server().http1().onWebSocket(ctx -> {
        }).onHttp(ctx -> ctx.addLastDecoder("normal", new HttpRequestAggregator())).onSse(ctx -> {
            ctx.addLastDecoder("events", new HttpRequestAggregator());
            ctx.addLastDecoder("observe", observe);
        }).build();
        var client = new OkHttpClient.Builder().callTimeout(4, TimeUnit.SECONDS).build();
        try (var neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, p -> {
                if (p.getData() instanceof FullHttpRequest request) {
                    var channel = (NetChannel) p.getSource();
                    boolean event = request.uri().equals("/events");
                    request.release();
                    if (event) {
                        channel.sendData(new SseEvent("hello"));
                        channel.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY));
                    } else {
                        var response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ByteBuf.wrap("plain".getBytes(UTF_8)));
                        response.setHeader(HttpHeaderNames.CONTENT_LENGTH, "5");
                        channel.sendData(response);
                    }
                }
            });
            var listener = neta.bind(LOOPBACK, app, TcpProvider.newConfig());
            String url = "http://127.0.0.1:" + listener.getListenPort();
            // 普通请求和待协商请求使用同一条连接，确认每次都按完整请求头重新选路。
            var request = new Request.Builder().url(url + (eventExpected ? "/events" : "/plain")).header("Accept", first);
            if (second != null) {
                request.addHeader("Accept", second);
            }
            var plain = new Request.Builder().url(url + "/plain").build();
            try (var response = client.newCall(request.build()).execute()) {
                assertEquals(eventExpected ? "data: hello\n\n" : "plain", response.body().string());
            }
            try (var response = client.newCall(plain).execute()) {
                assertEquals("plain", response.body().string());
            }
            assertEquals(eventExpected ? List.of("/events") : List.of(), List.copyOf(eventPaths));
        } finally {
            client.connectionPool().evictAll();
        }
    }

    @Test
    void oneSlotDrainsMultipleEventsAndDiscardsAnUnterminatedTail() throws Exception {
        var server = HttpServer.create(LOOPBACK, 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                // 同一响应块包含两条完整事件和一条缺少空行的尾消息。
                byte[] body = ("data: first\n\nid: 42\ndata: second\n\ndata: unfinished\n").getBytes(UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });

        var slots = new ProtoConfig();
        slots.setRcvSlotSize(1);
        var app = HttpBoot.client().http1().queues(slots).onSse(ctx -> {
        }).build();
        var events = new LinkedBlockingQueue<SseEvent>();
        server.start();
        try (var neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, p -> {
                if (p.getData() instanceof SseEvent event) {
                    events.add(event);
                }
            });
            var channel = neta.connectSync(server.getAddress(), app, TcpProvider.newConfig());
            for (int i = 0; i < 2; i++) {
                var request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/events");
                request.setHeader(HttpHeaderNames.HOST, "localhost");
                request.setHeader(HttpHeaderNames.ACCEPT, "text/event-stream");
                channel.sendData(request).get(3, TimeUnit.SECONDS);

                var first = events.poll(3, TimeUnit.SECONDS);
                var second = events.poll(3, TimeUnit.SECONDS);
                assertNotNull(first);
                assertNotNull(second);
                assertNull(first.getId());
                assertEquals("first", first.getData());
                assertEquals("42", second.getId());
                assertEquals("second", second.getData());
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void jdkServerAlternatesOrdinaryAndStreamingResponses() throws Exception {
        var server = HttpServer.create(LOOPBACK, 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                String type = path.equals("/plain") ? "text/plain" : "Text/Event-Stream; charset=utf-8";
                exchange.getResponseHeaders().add("Content-Type", type);
                exchange.sendResponseHeaders(path.equals("/error") ? 403 : 200, 0);
                exchange.getResponseBody().write("data: hello\r\n\r\n".getBytes(UTF_8));
            }
        });
        server.start();

        var received = new LinkedBlockingQueue<Object>();
        var outbound = new LinkedBlockingQueue<String>();
        ProtoHandler<FullHttpRequest, FullHttpRequest> observe = (ctx, src, dst) -> {
            while (src.hasMore() && dst.hasSlot()) {
                outbound.add(src.peekMessage().uri());
                dst.offerMessage(src.takeMessage());
            }
            return ProtoStatus.Next;
        };
        var app = HttpBoot.client().http1().onSse(ctx -> {
        }).onHttp(ctx -> {
            ctx.addLastEncoder("request", observe);
            ctx.addLastDecoder("response", new HttpResponseAggregator(1024));
        }).build();
        try (var neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, p -> {
                if (p.getData() instanceof FullHttpResponse response) {
                    received.add(response.status().code());
                    response.release();
                } else {
                    received.add(p.getData());
                }
            });
            var channel = neta.connectSync(server.getAddress(), app, TcpProvider.newConfig());
            var paths = List.of("/plain", "/events", "/error", "/events");
            for (String path : paths) {
                var request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, path);
                request.setHeader(HttpHeaderNames.HOST, "localhost");
                request.setHeader(HttpHeaderNames.ACCEPT, "text/event-stream");
                channel.sendData(request).get(3, TimeUnit.SECONDS);
                Object result = received.poll(3, TimeUnit.SECONDS);
                if (path.equals("/events")) {
                    assertEquals("hello", assertInstanceOf(SseEvent.class, result).getData());
                } else {
                    assertEquals(path.equals("/error") ? 403 : 200, result);
                }
            }
            // 事件流结束后，下一次请求仍要经过普通 HTTP 请求编码器。
            assertEquals(paths, List.copyOf(outbound));
        } finally {
            server.stop(0);
        }
    }
}
