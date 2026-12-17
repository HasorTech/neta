/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.websocket.h2c;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2Context;
import net.hasor.neta.codec.http.websocket.*;

/** HTTP/1.1 Upgrade 到 HTTP/2。 */
public class H2cWebSocketClient {
    public static void main(String[] args) throws Exception {
        var replies = new ArrayBlockingQueue<String>(3);
        var soConfig = TcpProvider.newConfig();
        String scheme = "http";

        //
        ProtoInitializer http = ctx -> {
            ctx.addLastDecoder("response", new HttpResponseAggregator(4096));
        };
        ProtoInitializer initializer = HttpBoot.client().http1(h1 -> h1.h2c(true)).webSocket(ws -> ws.messageMode(true)).onHttp(http).onWebSocket(ctx -> {
        }).build();

        //
        try (NetManager server = new NetManager(); NetManager neta = new NetManager()) {
            var address = new InetSocketAddress("127.0.0.1", H2cWebSocketServer.listen(server));
            var channel = neta.connectSync(address, initializer, soConfig);
            channel.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof FullHttpResponse response) {
                    try {
                        String text = new String(response.content().asByteArray(), StandardCharsets.UTF_8);
                        replies.add("HTTP " + response.streamId() + ": " + response.status().code() + " " + text);
                    } finally {
                        response.release();
                    }
                } else if (payload.getData() instanceof WebSocketMessage message) {
                    try {
                        replies.add(new String(message.content().asByteArray(), StandardCharsets.UTF_8));
                    } finally {
                        message.release();
                    }
                }
            });
            // 握手事件沿收发两个方向传播，每条流只记录一次。
            var opened = ConcurrentHashMap.<Long>newKeySet();
            channel.subscribeEvent(payload -> {
                if (payload.getEvent().getData() instanceof WebSocketHandshakeEvent event && opened.add(event.streamId())) {
                    replies.add("WebSocket ready on stream " + event.streamId());
                } else if (payload.getEvent().getData() instanceof WebSocketCloseEvent event) {
                    replies.add("WebSocket closed: " + event.statusCode());
                }
            });

            // h2c 升级请求占用流 1，收到的业务响应已经是 HTTP/2。
            var upgrade = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/hello");
            upgrade.setHeader(HttpHeaderNames.HOST, "localhost");
            channel.sendData(upgrade);
            expect(replies, "HTTP 1: 200 hello");
            // 收到对端 SETTINGS 后，才能判断能否使用扩展 CONNECT。
            HttpBoot.whenProtocolReady(channel).get(5, TimeUnit.SECONDS);
            if (!channel.findProtoContext(Http2Context.class).isExtendedConnectEnabled()) {
                throw new IOException("Peer did not enable extended CONNECT");
            }
            var handshake = WebSocketUtils.createHttp2Handshake(WebSocketVersion.V13, "ws://localhost/echo");
            channel.sendData(handshake.streamId(3));
            expect(replies, "WebSocket ready on stream 3");

            // WebSocket 保持打开，同时在同一连接的另一条流上发普通 GET。
            channel.sendData(WebSocketUtils.textMessage(ByteBuf.wrap("ping".getBytes(StandardCharsets.UTF_8))).streamId(3));
            expect(replies, "echo:ping");
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/hello");
            request.scheme(scheme).streamId(5);
            request.setHeader(HttpHeaderNames.HOST, "localhost");
            channel.sendData(request);
            expect(replies, "HTTP 5: 200 hello");

            channel.sendData(WebSocketUtils.closeMessage(1000, null).streamId(3));
            expect(replies, "WebSocket closed: 1000");
            channel.close().get(5, TimeUnit.SECONDS);
        }
    }

    private static void expect(ArrayBlockingQueue<String> replies, String expected) throws Exception {
        String actual = replies.poll(5, TimeUnit.SECONDS);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
        System.out.println(actual);
    }

}
