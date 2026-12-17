/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.tls.tcp;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.MqttQoS;
import net.hasor.neta.codec.net.mqtt.MqttVersion;
import net.hasor.neta.codec.net.mqtt.message.*;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslUtils;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * 通过 TLS 加密的 TCP 连接发送 MQTT 5 温度消息。
 *
 * <pre>{@code
 * TCP + TLS <-> MqttDuplex
 * client -> CONNECT    -> server -> CONNACK   -> client
 * client -> PUBLISH(7) -> server -> PUBACK(7) -> client
 * client -> DISCONNECT -> server
 * }</pre>
 */
public class TlsTcpClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 12881);
        var soConfig = TcpProvider.newConfig();
        var tls = createSslConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.nextDuplex("tls", new SslDuplex(tls))//
                    .nextDuplex("mqtt", new MqttDuplex());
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

            System.out.println("[客户端] 发送 DISCONNECT");
            channel.sendData(new MqttDisconnectMessage()).get(5, TimeUnit.SECONDS);
            channel.close().get(5, TimeUnit.SECONDS);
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
        return tls;
    }
}
