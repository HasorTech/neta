/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.tls.quic;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.MqttQoS;
import net.hasor.neta.codec.net.mqtt.MqttVersion;
import net.hasor.neta.codec.net.mqtt.message.*;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * 在一条 QUIC 双向流上完成 MQTT 5 连接和发布。
 *
 * <pre>{@code
 * QUIC (TLS 1.3) <-> bidi stream <-> MqttDuplex
 * client -> CONNECT    -> server -> CONNACK   -> client
 * client -> PUBLISH(7) -> server -> PUBACK(7) -> client
 * client -> DISCONNECT -> server
 * }</pre>
 */
public class TlsQuicClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 12883);
        var soConfig = QuicProvider.newConfig();
        soConfig.setSslConfig(createSslConfig());

        //
        ProtoInitializer initializer = ctx -> {
            // 父连接负责管理流，MQTT 编解码器装在子流上。
            if (ctx.getChannel() instanceof QuicStreamChannel) {
                ctx.nextDuplex("stream", new QuicMessageByteBufDuplex())//
                        .nextDuplex("mqtt", new MqttDuplex());
            }
        };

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
            var channel = connection.newBidiStreamSync();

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

            // 发送 DISCONNECT 后关闭输出，等待对端也结束这条流。
            channel.onClose(stream -> {
                replies.offer("stream closed");
            });

            System.out.println("[客户端] 发送 DISCONNECT");
            channel.sendData(new MqttDisconnectMessage()).get(5, TimeUnit.SECONDS);
            channel.shutdownOutput().get(5, TimeUnit.SECONDS);
            expect(replies, "stream closed");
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
        tls.setAppProtocol(new String[] { "mqtt" });
        return tls;
    }
}
