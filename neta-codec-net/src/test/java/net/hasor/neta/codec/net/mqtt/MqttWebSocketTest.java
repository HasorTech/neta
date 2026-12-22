/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.net.mqtt;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoChannel;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpBoot;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeEvent;
import net.hasor.neta.codec.http.websocket.WebSocketMessageByteBufDuplex;
import net.hasor.neta.codec.http.websocket.WebSocketUtils;
import net.hasor.neta.codec.http.websocket.WebSocketVersion;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class MqttWebSocketTest {
    @ParameterizedTest(name = "MQTT 5 over WebSocket, TLS={0}")
    @ValueSource(booleans = { false, true })
    void mqtt5ExchangeOverHttpUpgrade(boolean secure) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var pipeline = secure ? withTls(MqttTlsTest.serverTls(), broker()) : broker();
            var listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pipeline, TcpProvider.newConfig());
            var accepted = new ArrayBlockingQueue<SoChannel<?>>(1);
            listener.onAccept(accepted::add);
            var address = new InetSocketAddress("127.0.0.1", listener.getListenPort());
            NetChannel sender = connect(client, address, secure);
            var peer = accepted.poll(5, TimeUnit.SECONDS);
            assertNotNull(peer);
            MqttExchange.exchange(sender, MqttVersion.MQTT_5);
            if (secure) {
                MqttTlsTest.assertCloseNotify(sender, peer);
            }
        }
    }

    private static ProtoInitializer withTls(SslConfig tls, ProtoInitializer http) {
        return ctx -> {
            ctx.addLast("tls", new SslDuplex(tls));
            http.config(ctx);
        };
    }

    static ProtoInitializer broker() {
        return HttpBoot.server().http1().webSocket(ws -> {
            ws.messageMode(true).handshakeAuthorizer((context, request, reply) -> {
                String protocols = request.requestedProtocols();
                boolean offered = StringUtils.isNotBlank(protocols) && Arrays.stream(StringUtils.split(protocols, ',')).anyMatch(token -> StringUtils.equals("mqtt", StringUtils.trim(token)));
                if (!StringUtils.equals("/mqtt", request.requestPath()) || !offered) {
                    reply.reject();
                    return;
                }
                var headers = new DefaultHttpHeaders();
                try {
                    headers.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "mqtt");
                    reply.accept(headers);
                } finally {
                    headers.release();
                }
            });
        }).onWebSocket(ctx -> {
            ctx.addLast(new WebSocketMessageByteBufDuplex());
            ctx.addLast(new MqttDuplex());
            ctx.addLast(new MiniBroker());
        }).build();
    }

    static NetChannel connect(NetManager client, InetSocketAddress address, boolean secure) throws Exception {
        var http = HttpBoot.client().http1().webSocket(ws -> ws.messageMode(true)).onWebSocket(ctx -> {
            ctx.addLast(new WebSocketMessageByteBufDuplex());
            ctx.addLast(new MqttDuplex());
        }).build();
        var pipeline = secure ? withTls(MqttTlsTest.clientTls(), http) : http;
        NetChannel channel = client.connectSync(address, pipeline, TcpProvider.newConfig());
        HttpBoot.whenProtocolReady(channel).get(5, TimeUnit.SECONDS);
        var opened = new ArrayBlockingQueue<WebSocketHandshakeEvent>(1);
        var subscription = channel.subscribeEvent(p -> p.getEvent().getData() instanceof WebSocketHandshakeEvent, p -> opened.offer((WebSocketHandshakeEvent) p.getEvent().getData()));
        try {
            String host = secure ? "wss://localhost" : "ws://" + address.getHostString();
            String uri = host + ":" + address.getPort() + "/mqtt";
            var request = WebSocketUtils.createHandshake(WebSocketVersion.V13, uri);
            request.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "mqtt");
            channel.sendData(request).get(5, TimeUnit.SECONDS);
            var result = opened.poll(5, TimeUnit.SECONDS);
            assertNotNull(result, "WebSocket handshake");
            assertTrue(result.isClient());
            assertEquals("mqtt", result.subProtocol());
            return channel;
        } finally {
            subscription.unSubscribe();
        }
    }
}
