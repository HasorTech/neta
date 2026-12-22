/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.http.sse;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import com.sun.net.httpserver.HttpServer;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.sse.SseEvent;

/** 订阅事件流，观察心跳和多行 data 如何转换为业务消息。 */
public class SseClient {
    public static void main(String[] args) throws Exception {
        var server = startServer();
        var events = new LinkedBlockingQueue<SseEvent>();

        // onSse 已按空行拆分事件，直接交给订阅者。
        ProtoInitializer initializer = HttpBoot.client().http1().onSse(ctx -> {
        }).build();

        try (NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof SseEvent event) {
                    events.add(event);
                }
            });
            var channel = neta.connectSync(server.getAddress(), initializer, TcpProvider.newConfig());
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/news");
            request.setHeader(HttpHeaderNames.HOST, "localhost");
            request.setHeader(HttpHeaderNames.ACCEPT, HttpHeaderValues.TEXT_EVENT_STREAM);
            channel.sendData(request);

            for (int i = 0; i < 2; i++) {
                var event = events.poll(5, TimeUnit.SECONDS);
                if (event == null) {
                    throw new IOException("等待事件超时");
                }
                System.out.println(event.getId() + " " + event.getEvent() + " " + event.getData());
            }
        } finally {
            server.stop(0);
        }
    }

    private static HttpServer startServer() throws IOException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/news", exchange -> {
            try (exchange) {
                exchange.getResponseHeaders().set("Content-Type", "text/event-stream");
                exchange.sendResponseHeaders(200, 0);
                var out = exchange.getResponseBody();
                out.write(": heartbeat\n\nid: 1\nevent: news\ndata: 标题\ndata: 正文\n\n".getBytes(StandardCharsets.UTF_8));
                out.flush();
                out.write("id: 2\ndata: 完成\n\n".getBytes(StandardCharsets.UTF_8));
            }
        });
        server.start();
        return server;
    }
}
