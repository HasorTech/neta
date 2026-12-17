/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.tls.websocket.http2;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.HttpBoot;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.h2.Http2StreamCloseEvent;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.MqttQoS;
import net.hasor.neta.codec.net.mqtt.MqttVersion;
import net.hasor.neta.codec.net.mqtt.message.*;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslUtils;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * HTTP/2 扩展 CONNECT 选中 mqtt 子协议后，每个二进制消息承载一个 MQTT 报文。
 *
 * <pre>{@code
 * TCP + TLS <-> HTTP/2 <-> WebSocket(mqtt) <-> MqttDuplex
 * client -> CONNECT    -> server -> CONNACK   -> client
 * client -> PUBLISH(7) -> server -> PUBACK(7) -> client
 * client -> DISCONNECT -> server
 * }</pre>
 */
public class Http2WssClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 12888);
        var soConfig = TcpProvider.newConfig();
        var tls = createSslConfig();

        //
        var streams = new ArrayBlockingQueue<ProtoContext>(1);
        ProtoInitializer initializer = ctx -> {
            ctx.nextDuplex("tls", new SslDuplex(tls))//
                    .nextInitializer(HttpBoot.client()//
                            .http2()//
                            .webSocket(ws -> {
                                ws.messageMode(true);
                            }).onWebSocket(socket -> {
                                socket.nextDuplex("binary", new WebSocketMessageByteBufDuplex())//
                                        .nextDuplex("mqtt", new MqttDuplex());

                                // MQTT 报文不带 HTTP/2 流 ID，后续通过这条流的上下文发送。
                                streams.add(socket);
                            }).build());
        };

        //
        try (NetManager neta = new NetManager()) {
            var replies = new ArrayBlockingQueue<String>(4);
            neta.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, p -> {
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
            var channel = neta.connectSync(address, initializer, soConfig);
            HttpBoot.whenProtocolReady(channel).get(5, TimeUnit.SECONDS);
            openWebSocket(channel, address.getPort());

            var stream = streams.poll(5, TimeUnit.SECONDS);
            if (stream == null) {
                throw new IOException("WebSocket 流尚未就绪");
            }

            var connect = new MqttConnectMessage();
            connect.setVersion(MqttVersion.MQTT_5);
            connect.setClientId("sensor01");
            connect.setCleanSession(true);
            System.out.println("[客户端] 发送 CONNECT " + connect.getVersion() + " clientId=" + connect.getClientId());
            stream.sendData(connect);
            expect(replies, "CONNACK SUCCESS");

            var publish = new MqttPublishMessage(MqttQoS.AT_LEAST_ONCE);
            publish.setTopic("room/temperature");
            publish.setPacketId(7);
            String value = "23°C";
            publish.setPayload(ByteBuf.wrap(value.getBytes(UTF_8)));
            System.out.println("[客户端] 发送 PUBLISH " + publish.getPacketId() + " " + publish.getTopic() + "=" + value);
            stream.sendData(publish);
            expect(replies, "PUBACK 7 SUCCESS");

            // 等待 WebSocket 关闭握手和请求流结束。
            channel.subscribeEvent(SubscribeMode.SYNC, p -> {
                if (p.getEvent().getData() instanceof WebSocketCloseEvent event) {
                    replies.offer("CLOSE " + event.statusCode());
                } else if (p.getEvent().getData() instanceof Http2StreamCloseEvent event && event.inbound() && event.streamId() == 1) {
                    replies.offer("END_STREAM");
                }
            });

            System.out.println("[客户端] 发送 DISCONNECT");
            stream.sendData(new MqttDisconnectMessage());
            expect(replies, "CLOSE 1000");
            expect(replies, "END_STREAM");
            channel.close().get(5, TimeUnit.SECONDS);
        }
    }

    private static void openWebSocket(NetChannel channel, int port) throws Exception {
        var opened = new ArrayBlockingQueue<WebSocketHandshakeEvent>(1);
        channel.subscribeEvent(p -> {
            if (p.getEvent().getData() instanceof WebSocketHandshakeEvent handshake) {
                opened.offer(handshake);
            }
        });

        var request = WebSocketUtils.createHttp2Handshake(WebSocketVersion.V13, "wss://localhost:" + port + "/mqtt");
        request.streamId(1); // 本例只在流 1 上建立 WebSocket。
        var version = request.protocolVersion();
        request.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "mqtt");
        channel.sendData(request).get(5, TimeUnit.SECONDS);

        var result = opened.poll(5, TimeUnit.SECONDS);
        if (result == null || !version.equals(result.requestProtocolVersion()) || !StringUtils.equals("mqtt", result.subProtocol())) {
            throw new IOException("未协商到 WebSocket 子协议 mqtt");
        }
        System.out.println("[客户端] " + version + " WebSocket " + result.requestPath() + " 子协议 " + result.subProtocol());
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
        tls.setAppProtocol(new String[] { "h2" });
        return tls;
    }
}
