/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPOutputStream;
import com.sun.net.httpserver.HttpServer;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.CodecException;
import net.hasor.neta.codec.ai.mcp.McpDecoder;
import net.hasor.neta.codec.ai.mcp.McpEncoder;
import net.hasor.neta.codec.ai.mcp.McpMessage;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.sse.SseEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class McpHttpTest {
    private final    NetManager                  manager  = new NetManager();
    private final    LinkedBlockingQueue<Object> received = new LinkedBlockingQueue<>();
    private final    McpEncoder                  encoder  = new McpEncoder(AiFraming.JSON);
    private final    McpDecoder                  decoder  = new McpDecoder(AiFraming.JSON);
    private          InetSocketAddress           address;
    private          ProtoInitializer            client;
    private          NetChannel                  connection;
    private          NetChannel                  peer;
    private volatile NetChannel                  abortedPeer;
    private          HttpVersion                 version;
    private          long                        nextId;

    @AfterEach
    void close() throws Exception {
        manager.close();
    }

    private void open(boolean h2, boolean gzip) throws Exception {
        var server = HttpBoot.server().onHttp(ctx -> ctx.addLastDecoder("body", new HttpRequestAggregator(65536)));
        var caller = HttpBoot.client().onHttp(ctx -> ctx.addLastDecoder("body", new HttpResponseAggregator(65536))).onSse(ctx -> {
            ProtoHandler<SseEvent, SseEvent> filter = (context, src, dst) -> {
                while (src.hasMore() && dst.hasSlot()) {
                    var event = src.takeMessage();
                    if ("endpoint".equals(event.getEvent())) {
                        received.add(event.getData());
                    } else {
                        dst.offerMessage(event);
                    }
                }
                return ProtoStatus.Next;
            };
            ctx.addLastDecoder("endpoint", filter);
            ctx.addLastDecoder("mcp", new McpDecoder().sse());
        });
        if (gzip) {
            server.compression(HttpBodyCoding.GZIP);
            caller.compression(HttpBodyCoding.GZIP);
        }
        if (h2) {
            server.http2();
            caller.http2();
        } else {
            server.http1();
            caller.http1();
        }
        manager.subscribe(PlayLoad::isInbound, payload -> {
            // Aborting a partial SSE event can reset the old peer after the next connection opens.
            if (payload.getSource() == abortedPeer && payload.getError() instanceof SoRcvException) {
                return;
            }
            if (payload.getError() != null) {
                received.add(payload.getError());
            } else if (payload.getData() instanceof FullHttpRequest request) {
                peer = (NetChannel) payload.getSource();
                received.add(request);
            } else {
                received.add(payload.getData());
            }
        });
        manager.subscribeEvent(p -> p.getEvent().getData() instanceof CodecException, p -> received.add(p.getEvent().getData()));
        var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), server.build(), TcpProvider.newConfig());
        address = new InetSocketAddress("127.0.0.1", listener.getListenPort());
        client = caller.build();
        connection = manager.connectSync(address, client, TcpProvider.newConfig());
        version = HttpBoot.whenProtocolReady(connection).get(5, TimeUnit.SECONDS);
        assertEquals(h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1, version);
        nextId = h2 ? 1 : 0;
    }

    private <T> T take(Class<T> type) throws Exception {
        return assertInstanceOf(type, received.poll(5, TimeUnit.SECONDS));
    }

    private long send(NetChannel channel, String path, McpMessage message) throws Exception {
        long id = nextId;
        if (version == HttpVersion.HTTP_2_0) {
            nextId += 2;
        }
        var body = message == null ? ByteBuf.EMPTY : encoder.encode(message);
        var request = new DefaultFullHttpRequest(version, message == null ? HttpMethod.GET : HttpMethod.POST, path, body);
        request.setHeader(HttpHeaderNames.HOST, "localhost");
        request.setHeader(HttpHeaderNames.ACCEPT, "application/json, text/event-stream");
        request.setHeader(HttpHeaderNames.CONTENT_TYPE, "application/json");
        request.setHeader(HttpHeaderNames.CONTENT_LENGTH, String.valueOf(body.readableBytes()));
        if (id != 0) {
            request.scheme("http");
        }
        channel.sendData(request.streamId(id)).get(5, TimeUnit.SECONDS);
        var actual = take(FullHttpRequest.class);
        try {
            assertEquals(id, actual.streamId());
            if (message != null) {
                assertEquals(message.getFields(), decoder.decode(new String(actual.content().asByteArray(), UTF_8)).getFields());
            }
        } finally {
            actual.release();
        }
        return id;
    }

    private void reply(long id, McpMessage message) throws Exception {
        var body = message == null ? ByteBuf.EMPTY : encoder.encode(message);
        var response = new DefaultFullHttpResponse(version, message == null ? HttpStatus.ACCEPTED : HttpStatus.OK, body);
        response.setHeader(HttpHeaderNames.CONTENT_TYPE, "application/json");
        response.setHeader(HttpHeaderNames.CONTENT_LENGTH, String.valueOf(body.readableBytes()));
        peer.sendData(response.streamId(id)).get(5, TimeUnit.SECONDS);
        var actual = take(FullHttpResponse.class);
        try {
            assertEquals(id, actual.streamId());
            if (message == null) {
                assertEquals(202, actual.status().code());
                assertEquals(0, actual.content().readableBytes());
            } else {
                assertEquals(message.getFields(), decoder.decode(new String(actual.content().asByteArray(), UTF_8)).getFields());
            }
        } finally {
            actual.release();
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,false", "false,true", "true,false", "true,true" })
    void mixedVersionsAndEmptyResponse(boolean h2, boolean gzip) throws Exception {
        open(h2, gzip);
        for (String schema : new String[] { "mcp", "mcp-latest" }) {
            try (var in = getClass().getResourceAsStream("/" + schema + ".samples")) {
                for (String sample : new String(in.readAllBytes(), UTF_8).lines().toList()) {
                    var pair = sample.split("\t");
                    var message = decoder.decode(pair[0]);
                    var id = send(connection, "/mcp", message);
                    reply(id, message.isNotification() ? null : decoder.decode(pair[1]));
                }
            }
        }
    }

    private void startEvents(long id) throws Exception {
        var headers = new DefaultLastHttpHeaders();
        headers.setHeader(HttpHeaderNames.CONTENT_TYPE, "text/event-stream; charset=utf-8");
        if (id == 0) {
            headers.setHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
        }
        peer.sendData(new Object[] { new DefaultHttpResponse(version, HttpStatus.OK).streamId(id), headers.streamId(id) }).get(5, TimeUnit.SECONDS);
    }

    private void event(long id, String text) throws Exception {
        peer.sendData(new DefaultHttpContent(ByteBuf.wrap(text.getBytes(UTF_8))).streamId(id)).get(5, TimeUnit.SECONDS);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void streamablePostReverseRequestAndFinalResponse(boolean h2) throws Exception {
        open(h2, false);
        var call = new McpMessage(Map.of("jsonrpc", "2.0", "id", "a", "method", "tools/list", "params", Map.of()));
        long id = send(connection, "/mcp", call);
        var original = peer;
        startEvents(id);
        event(id, "id: e1\ndata: {\"jsonrpc\":\"2.0\",\"id\":\"a\",");
        event(id, "\"method\":\"ping\"}\n\n");
        var ping = take(McpMessage.class);
        assertEquals("ping", ping.getMethod());
        assertEquals("e1", ping.getEventId());
        assertEquals(id, ping.getStreamId());
        var other = h2 ? connection : manager.connectSync(address, client, TcpProvider.newConfig());
        long back = send(other, "/mcp", new McpMessage(Map.of("jsonrpc", "2.0", "id", ping.getId(), "result", Map.of())));
        reply(back, null);
        peer = original;
        var result = new McpMessage(Map.of("jsonrpc", "2.0", "id", call.getId(), "result", Map.of("tools", java.util.List.of())));
        event(id, "data: " + encoder.encodeEvent(result).getData() + "\n\n");
        var response = take(McpMessage.class);
        assertEquals(id, response.getStreamId());
        assertEquals(call.getId(), response.getId());
        peer.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(id)).get(5, TimeUnit.SECONDS);
    }

    @Test
    void legacyEndpointMalformedEventAndReconnect() throws Exception {
        open(false, false);
        for (int round = 0; round < 2; round++) {
            long id = send(connection, "/events", null);
            startEvents(id);
            event(id, "event: endpoint\ndata: /post?session=1\n\n");
            assertEquals("/post?session=1", take(String.class));
            event(id, "event: message\ndata: {bad}\n\n");
            take(CodecException.class);
            event(id, "id: 42\nevent: message\ndata: {\"method\":\"notifications/tools/list_changed\"}\n\n");
            var notification = take(McpMessage.class);
            assertTrue(notification.isNotification());
            assertEquals("42", notification.getEventId());
            assertEquals("message", notification.getEventName());
            event(id, "data: {\"method\":\"truncated");
            abortedPeer = peer;
            connection.closeNow();
            if (round == 0) {
                connection = manager.connectSync(address, client, TcpProvider.newConfig());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void chunkedGzipBodyFromJdkPeer(boolean sse) throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var accepted = new java.util.concurrent.CompletableFuture<String>();
        server.createContext("/mcp", exchange -> {
            try (exchange) {
                accepted.complete(exchange.getRequestHeaders().getFirst("Accept-Encoding"));
                exchange.getResponseHeaders().set("Content-Encoding", "gzip");
                exchange.getResponseHeaders().set("Content-Type", sse ? "text/event-stream" : "application/json");
                exchange.sendResponseHeaders(200, 0);
                try (var out = new GZIPOutputStream(exchange.getResponseBody(), true)) {
                    out.write(((sse ? "data: " : "") + "{\"jsonrpc\":\"2.0\",\"id\":1,").getBytes(UTF_8));
                    out.flush();
                    out.write(("\"result\":{\"text\":\"你好\"}}" + (sse ? "\n\n" : "")).getBytes(UTF_8));
                }
            }
        });
        server.start();
        try {
            var boot = HttpBoot.client().http1().compression(HttpBodyCoding.GZIP).onHttp(ctx -> ctx.addLastDecoder("body", new HttpResponseAggregator(4096))).onSse(ctx -> ctx.addLastDecoder("mcp", new McpDecoder().sse())).build();
            var channel = manager.connectSync(server.getAddress(), boot, TcpProvider.newConfig());
            channel.subscribe(PlayLoad::isInbound, p -> received.add(p.getData()));
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/mcp");
            request.setHeader(HttpHeaderNames.HOST, "localhost");
            request.setHeader(HttpHeaderNames.ACCEPT, "application/json, text/event-stream");
            channel.sendData(request).get(5, TimeUnit.SECONDS);
            assertTrue(accepted.get(5, TimeUnit.SECONDS).contains("gzip"));
            McpMessage result;
            if (sse) {
                result = take(McpMessage.class);
            } else {
                var response = take(FullHttpResponse.class);
                try {
                    result = decoder.decode(new String(response.content().asByteArray(), UTF_8));
                } finally {
                    response.release();
                }
            }
            assertEquals(Map.of("text", "你好"), result.getResult());
        } finally {
            server.stop(0);
        }
    }
}
