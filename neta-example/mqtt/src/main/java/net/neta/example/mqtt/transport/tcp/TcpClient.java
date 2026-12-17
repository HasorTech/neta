/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.transport.tcp;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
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
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * 通过 TCP 连接发送 MQTT 5 温度消息。
 *
 * <pre>{@code
 * TCP <-> MqttDuplex
 * client -> CONNECT    -> server -> CONNACK   -> client
 * client -> PUBLISH(7) -> server -> PUBACK(7) -> client
 * client -> DISCONNECT -> server
 * }</pre>
 */
public class TcpClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 11881);
        var soConfig = TcpProvider.newConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.nextDuplex("mqtt", new MqttDuplex());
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
}
