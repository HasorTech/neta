/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.net.InetSocketAddress;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import com.sun.net.httpserver.HttpServer;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.ai.openresponses.OpenResponsesDecoder;
import net.hasor.neta.codec.ai.openresponses.OpenResponsesMessage;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class AiSseTest {
    static String response() throws java.io.IOException {
        try (var in = AiSseTest.class.getResourceAsStream("/response.json")) {
            return new String(in.readAllBytes(), UTF_8).replace("\n", "");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void httpBootDeliversEventsBeforeResponseEnds(boolean gzip) throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var received = new LinkedBlockingQueue<OpenResponsesMessage>();
        var resume = new java.util.concurrent.CountDownLatch(1);
        server.createContext("/responses", exchange -> {
            try (exchange) {
                exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
                if (gzip) {
                    exchange.getResponseHeaders().set("Content-Encoding", "gzip");
                }
                exchange.sendResponseHeaders(200, 0);
                try (var out = gzip ? new java.util.zip.GZIPOutputStream(exchange.getResponseBody(), true) : exchange.getResponseBody()) {
                    out.write("""
                            : heartbeat
                            id: 7
                            event: response.output_text.delta
                            data: {"type":"response.output_text.delta","sequence_number":1,
                            data: "item_id":"m","output_index":0,"content_index":0,"delta":"你好"}
                            
                            """.getBytes(UTF_8));
                    out.flush();
                    if (resume.await(10, TimeUnit.SECONDS)) {
                        out.write("""
                                event: response.completed
                                data: {"type":"response.completed","sequence_number":2,"response":%s}
                                
                                data: [DONE]
                                
                                """.formatted(response()).getBytes(UTF_8));
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
        try (var neta = new NetManager()) {
            var client = HttpBoot.client().http1();
            if (gzip) {
                client.compression(HttpBodyCoding.GZIP);
            }
            var pipeline = client.onSse(ctx -> ctx.nextDecoder("responses", new OpenResponsesDecoder().sse())).build();
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof OpenResponsesMessage item) {
                    received.add(item);
                }
            });
            var channel = neta.connectSync(server.getAddress(), pipeline, TcpProvider.newConfig());
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/responses");
            request.setHeader(HttpHeaderNames.HOST, "localhost");
            request.setHeader(HttpHeaderNames.ACCEPT, HttpHeaderValues.TEXT_EVENT_STREAM);
            channel.sendData(request);

            var first = received.poll(5, TimeUnit.SECONDS);
            assertNotNull(first);
            assertEquals("7", first.getEventId());
            assertEquals("你好", first.get("delta"));
            resume.countDown();
            var last = received.poll(5, TimeUnit.SECONDS);
            assertNotNull(last);
            assertEquals("response.completed", last.getType());
            var done = received.poll(5, TimeUnit.SECONDS);
            assertNotNull(done);
            assertTrue(done.isDone());
        } finally {
            resume.countDown();
            server.stop(0);
        }
    }
}
