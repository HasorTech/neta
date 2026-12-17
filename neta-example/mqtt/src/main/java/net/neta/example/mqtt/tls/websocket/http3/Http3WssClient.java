/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.tls.websocket.http3;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.h3.Http3ConnectionHandler;
import net.hasor.neta.codec.http.h3.Http3Context;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.MqttQoS;
import net.hasor.neta.codec.net.mqtt.MqttVersion;
import net.hasor.neta.codec.net.mqtt.message.*;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * HTTP/3 扩展 CONNECT 选中 mqtt 子协议后，每个二进制消息承载一个 MQTT 报文。
 *
 * <pre>{@code
 * QUIC (TLS 1.3) <-> HTTP/3 <-> WebSocket(mqtt) <-> MqttDuplex
 * client -> CONNECT    -> server -> CONNACK   -> client
 * client -> PUBLISH(7) -> server -> PUBACK(7) -> client
 * client -> DISCONNECT -> server
 * }</pre>
 */
public class Http3WssClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 12889);
        var soConfig = QuicProvider.newConfig();
        soConfig.setSslConfig(createSslConfig());

        //
        ProtoInitializer initializer = Http3ConnectionHandler.withDefaults(null, ctx -> {
            if (!(ctx.getChannel() instanceof QuicStreamChannel stream) || !stream.isBidi()) {
                return;
            }

            // 扩展 CONNECT 成功后，同一条请求流切换到 WebSocket 分支。
            ctx.<HttpObject, HttpObject>nextRouteAsStatic("websocket-route", "http", routes -> {
                routes.branch("http", http -> {
                    var connect = new WebSocketClientUpgradeRouteDuplex(//
                            routes.control(), WebSocketVersion.V13, "ws");
                    http.nextDuplex("connect", connect);
                }).branch("ws", ws -> {
                    ws.nextDuplex("frame", new WebSocketFrameDuplex(WebSocketVersion.V13))//
                            .nextDuplex("message", new WebSocketMessageDuplex())//
                            .nextDuplex("binary", new WebSocketMessageByteBufDuplex())//
                            .nextDuplex("mqtt", new MqttDuplex());
                });
            });
        });

        //
        try (NetManager neta = new NetManager()) {
            var replies = new ArrayBlockingQueue<String>(4);
            neta.subscribe(data -> {
                return data.isInbound() && data.getSource() instanceof QuicStreamChannel stream && stream.isBidi();
            }, SubscribeMode.SYNC, p -> {
                if (!p.isSuccess()) {
                    System.err.println(p.getError());
                } else if (p.getData() instanceof MqttMessage message) {
                    try {
                        if (message instanceof MqttConnAckMessage ack) {
                            replies.add("CONNACK " + ack.getReasonCode());
                        } else if (message instanceof MqttPubAckMessage ack) {
                            replies.add("PUBACK " + ack.getPacketId() + " " + ack.getReasonCode());
                        }
                    } finally {
                        message.release();
                    }
                }
            });

            //
            var connection = (QuicChannel) neta.connectSync(address, initializer, soConfig);
            awaitSettings(connection.findProtoContext(Http3Context.class));
            var channel = connection.newBidiStreamSync();
            openWebSocket(channel, address.getPort());

            var connect = new MqttConnectMessage();
            connect.setVersion(MqttVersion.MQTT_5);
            connect.setClientId("sensor01");
            connect.setCleanSession(true);
            System.out.println("[客户端] 发送 CONNECT " + connect.getVersion() + " clientId=" + connect.getClientId());
            channel.sendData(connect);
            expect(replies, "CONNACK SUCCESS");

            var publish = new MqttPublishMessage(MqttQoS.AT_LEAST_ONCE);
            publish.setTopic("room/temperature");
            publish.setPacketId(7);
            String value = "23°C";
            publish.setPayload(ByteBuf.wrap(value.getBytes(UTF_8)));
            System.out.println("[客户端] 发送 PUBLISH " + publish.getPacketId() + " " + publish.getTopic() + "=" + value);
            channel.sendData(publish);
            expect(replies, "PUBACK 7 SUCCESS");

            // 等待 WebSocket 关闭握手和请求流结束。
            channel.onClose(stream -> {
                replies.offer("stream closed");
            });
            channel.subscribeEvent(SubscribeMode.SYNC, p -> {
                if (p.getEvent().getData() instanceof WebSocketCloseEvent event) {
                    replies.offer("CLOSE " + event.statusCode());
                }
            });

            System.out.println("[客户端] 发送 DISCONNECT");
            channel.sendData(new MqttDisconnectMessage());
            expect(replies, "CLOSE 1000");
            expect(replies, "stream closed");
        }
    }

    private static void openWebSocket(NetChannel channel, int port) throws Exception {
        var opened = new ArrayBlockingQueue<WebSocketHandshakeEvent>(1);
        channel.subscribeEvent(p -> {
            if (p.getEvent().getData() instanceof WebSocketHandshakeEvent handshake) {
                opened.offer(handshake);
            }
        });

        var request = WebSocketUtils.createHttp3Handshake(WebSocketVersion.V13, "wss://localhost:" + port + "/mqtt");
        var version = request.protocolVersion();
        request.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "mqtt");
        channel.sendData(request).get(5, TimeUnit.SECONDS);

        var result = opened.poll(5, TimeUnit.SECONDS);
        if (result == null || !version.equals(result.requestProtocolVersion()) || !StringUtils.equals("mqtt", result.subProtocol())) {
            throw new IOException("未协商到 WebSocket 子协议 mqtt");
        }
        System.out.println("[客户端] " + version + " WebSocket " + result.requestPath() + " 子协议 " + result.subProtocol());
    }

    private static void awaitSettings(Http3Context http) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!http.isReady() && !http.isFailed() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        if (!http.enableConnectProtocol()) {
            throw new IOException("未收到允许扩展 CONNECT 的 HTTP/3 SETTINGS", http.failure());
        }
    }

    private static void expect(ArrayBlockingQueue<String> replies, String expected) throws Exception {
        String reply = replies.poll(5, TimeUnit.SECONDS);
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("期望 " + expected + "，收到 " + reply);
        }
        System.out.println("[客户端] 收到 " + reply);
    }

    private static SslConfig createSslConfig() throws Exception {
        var trust = KeyStore.getInstance(KeyStore.getDefaultType());
        trust.load(null, null);
        try (var cert = ResourcesUtils.getResourceAsStream("ssl/ca.crt")) {
            trust.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(cert)[0]);
        }

        var tls = new SslConfig();
        tls.setKeyStore(trust);
        tls.setPeerHost("localhost");
        tls.setSniHostName("localhost");
        tls.setEndpointAlgorithm("HTTPS");
        tls.setAppProtocol(new String[] { "h3" });
        return tls;
    }
}
