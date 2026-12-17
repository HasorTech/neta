/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.websocket.http2.tls;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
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
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslUtils;

/** WebSocket 回显示例。 */
public class TlsHttp2WebSocketClient {
    public static void main(String[] args) throws Exception {
        var replies = new ArrayBlockingQueue<String>(3);
        var soConfig = TcpProvider.newConfig();
        var sslConfig = createSslConfig();
        String scheme = "https";

        //
        ProtoInitializer http = ctx -> {
            ctx.addLastDecoder("response", new HttpResponseAggregator(4096));
        };
        ProtoInitializer pipeline = HttpBoot.client()//
                .http2()//
                .webSocket(ws -> ws.messageMode(true))//
                .onHttp(http)//
                .onWebSocket(socket -> {
                }).build();
        ProtoInitializer initializer = ctx -> {
            ctx.nextDuplex("ssl", new SslDuplex(sslConfig))//
                    .nextInitializer(pipeline);
        };

        //
        try (NetManager server = new NetManager(); NetManager neta = new NetManager()) {
            var address = new InetSocketAddress("127.0.0.1", TlsHttp2WebSocketServer.listen(server));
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

            // 收到对端 SETTINGS 后，才能判断能否使用扩展 CONNECT。
            HttpBoot.whenProtocolReady(channel).get(5, TimeUnit.SECONDS);
            if (!channel.findProtoContext(Http2Context.class).isExtendedConnectEnabled()) {
                throw new IOException("Peer did not enable extended CONNECT");
            }
            var handshake = WebSocketUtils.createHttp2Handshake(WebSocketVersion.V13, "wss://localhost/echo");
            channel.sendData(handshake.streamId(1));
            expect(replies, "WebSocket ready on stream 1");

            // WebSocket 保持打开，同时在同一连接的另一条流上发普通 GET。
            channel.sendData(WebSocketUtils.textMessage(ByteBuf.wrap("ping".getBytes(StandardCharsets.UTF_8))).streamId(1));
            expect(replies, "echo:ping");
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/hello");
            request.scheme(scheme).streamId(3);
            request.setHeader(HttpHeaderNames.HOST, "localhost");
            channel.sendData(request);
            expect(replies, "HTTP 3: 200 hello");

            channel.sendData(WebSocketUtils.closeMessage(1000, null).streamId(1));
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

    private static SslConfig createSslConfig() throws GeneralSecurityException, IOException {
        var sslConfig = new SslConfig();
        var trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (var certificate = TlsHttp2WebSocketClient.class.getResourceAsStream("/ssl/ca.crt")) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setKeyStore(trustStore);
        sslConfig.setEndpointAlgorithm("HTTPS");
        sslConfig.setPeerHost("localhost");
        sslConfig.setAppProtocol(new String[] { "h2" });
        return sslConfig;
    }
}
