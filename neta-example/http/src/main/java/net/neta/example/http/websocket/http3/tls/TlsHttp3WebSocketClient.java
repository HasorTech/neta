/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.websocket.http3.tls;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.Http3Context;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/** 通过 HTTP/3 Extended CONNECT 建立一条独立的 WebSocket 流。 */
public class TlsHttp3WebSocketClient {
    public static void main(String[] args) throws Exception {
        var replies = new ArrayBlockingQueue<String>(3);
        var soConfig = QuicProvider.newConfig();
        soConfig.setSslConfig(createSslConfig());

        //
        ProtoInitializer initializer = HttpBoot.client().http3()//
                .webSocket(ws -> ws.messageMode(true))//
                .onHttp(ctx -> ctx.addLastDecoder("response", new HttpResponseAggregator(4096)))//
                .onWebSocket(ctx -> {
                }).build();

        //
        try (NetManager server = new NetManager(); NetManager neta = new NetManager()) {
            var address = new InetSocketAddress("127.0.0.1", TlsHttp3WebSocketServer.listen(server));
            var connection = (QuicChannel) neta.connectSync(address, initializer, soConfig);
            HttpBoot.whenProtocolReady(connection).get(5, TimeUnit.SECONDS);
            if (!connection.findProtoContext(Http3Context.class).enableConnectProtocol()) {
                throw new IOException("对端未启用 HTTP/3 扩展 CONNECT");
            }

            // 只在这条双向流上升级为 WebSocket。
            var socket = connection.newBidiStreamSync();
            var opened = new ArrayBlockingQueue<WebSocketHandshakeEvent>(1);
            socket.subscribeEvent(SubscribeMode.SYNC, payload -> {
                if (payload.getEvent().getData() instanceof WebSocketHandshakeEvent event) {
                    opened.offer(event);
                } else if (payload.getEvent().getData() instanceof WebSocketCloseEvent event) {
                    replies.add("WebSocket closed: " + event.statusCode());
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
            socket.sendData(WebSocketUtils.createHttp3Handshake(WebSocketVersion.V13, "wss://localhost/echo"));
            if (opened.poll(5, TimeUnit.SECONDS) == null) {
                throw new IOException("WebSocket 握手超时");
            }
            socket.sendData(WebSocketUtils.textMessage(ByteBuf.wrap("ping".getBytes(StandardCharsets.UTF_8))));
            expect(replies, "echo:ping");

            // WebSocket 保持打开，在同一连接的另一条流上发普通 GET。
            var http = connection.newBidiStreamSync();
            http.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof FullHttpResponse response) {
                    try {
                        String text = new String(response.content().asByteArray(), StandardCharsets.UTF_8);
                        replies.add("HTTP/3 " + response.status().code() + " " + text);
                    } finally {
                        response.release();
                    }
                }
            });
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.GET, "/hello");
            request.scheme("https").setHeader(HttpHeaderNames.HOST, "localhost");
            http.sendData(request);
            expect(replies, "HTTP/3 200 hello");

            // 等待双方的 FIN，再关闭父连接。
            socket.onClose(stream -> replies.offer("stream closed"));
            socket.sendData(WebSocketUtils.closeMessage(1000, null));
            expect(replies, "WebSocket closed: 1000");
            expect(replies, "stream closed");
        }
    }

    private static void expect(ArrayBlockingQueue<String> replies, String expected) throws Exception {
        String actual = replies.poll(5, TimeUnit.SECONDS);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
        System.out.println(actual);
    }

    private static SslConfig createSslConfig() throws GeneralSecurityException, IOException {
        var sslConfig = new SslConfig();
        var trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (var certificate = TlsHttp3WebSocketClient.class.getResourceAsStream("/ssl/ca.crt")) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setKeyStore(trustStore);
        sslConfig.setEndpointAlgorithm("HTTPS");
        sslConfig.setPeerHost("localhost");
        sslConfig.setAppProtocol(new String[] { "h3" });
        return sslConfig;
    }
}
