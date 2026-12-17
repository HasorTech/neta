/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.support.netty;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.MqttQoS;
import net.hasor.neta.codec.net.mqtt.MqttReasonCode;
import net.hasor.neta.codec.net.mqtt.MqttVersion;
import net.hasor.neta.codec.net.mqtt.message.MqttConnAckMessage;
import net.hasor.neta.codec.net.mqtt.message.MqttConnectMessage;
import net.hasor.neta.codec.net.mqtt.message.MqttDisconnectMessage;
import net.hasor.neta.codec.net.mqtt.message.MqttPublishMessage;
import net.neta.example.mqtt.support.ArtemisMqttServer;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Neta 发布一条温度消息。QoS 0 没有 PUBACK，直接看 Netty 订阅者收到了什么。
 *
 * <pre>{@code
 * Neta                  Artemis                 Netty
 *   |                      | <-- SUBSCRIBE ------- |
 *   |                      | --- SUBACK ---------> |
 *   | --- CONNECT -------> |                       |
 *   | <-- CONNACK -------- |                       |
 *   | --- PUBLISH(23°C) -> | --- PUBLISH(23°C) --> |
 * }</pre>
 */
public class NetaPublisher {
    public static void main(String[] args) throws Exception {
        var soConfig = TcpProvider.newConfig();
        ProtoInitializer initializer = ctx -> {
            ctx.addLast("mqtt", new MqttDuplex());
        };

        // 先让 Netty 订阅，避免错过这条非保留消息。
        try (var broker = ArtemisMqttServer.start(); //
             var subscriber = new NettyMqttClient(broker.getAddress());//
             NetManager neta = new NetManager()) {

            subscribeWithNetty(subscriber);

            var replies = new ArrayBlockingQueue<MqttReasonCode>(1);
            neta.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, p -> {
                if (!p.isSuccess()) {
                    System.err.println(p.getError());
                } else if (p.getData() instanceof MqttConnAckMessage ack) {
                    try {
                        replies.add(ack.getReasonCode());
                    } finally {
                        ack.release();
                    }
                }
            });

            var channel = neta.connectSync(broker.getAddress(), initializer, soConfig);
            var connect = new MqttConnectMessage();
            connect.setVersion(MqttVersion.MQTT_3_1_1);
            connect.setClientId("neta-publisher");
            connect.setCleanSession(true);
            channel.sendData(connect);
            if (replies.poll(5, TimeUnit.SECONDS) != MqttReasonCode.SUCCESS) {
                throw new IOException("MQTT 连接未被接受");
            }

            var publish = new MqttPublishMessage(MqttQoS.AT_MOST_ONCE);
            publish.setTopic("room/temperature");
            publish.setPayload(ByteBuf.wrap("23°C".getBytes(UTF_8)));
            System.out.println("[Neta 发布] " + publish.getTopic() + "=" + new String(publish.getPayload().asByteArray(), UTF_8));
            channel.sendData(publish);

            var message = subscriber.receive(io.netty.handler.codec.mqtt.MqttPublishMessage.class);
            String result;
            try {
                result = message.variableHeader().topicName() + "=" + message.payload().toString(UTF_8);
            } finally {
                message.release();
            }
            if (!StringUtils.equals("room/temperature=23°C", result)) {
                throw new IOException("Netty 收到意外结果 " + result);
            }
            System.out.println("[Netty 收到] " + result);
            channel.sendData(new MqttDisconnectMessage()).get(5, TimeUnit.SECONDS);
        }
    }

    private static void subscribeWithNetty(NettyMqttClient subscriber) throws IOException {
        subscriber.send(MqttMessageBuilders.subscribe().messageId(1).addSubscription(io.netty.handler.codec.mqtt.MqttQoS.AT_MOST_ONCE, "room/temperature").build());
        var ack = subscriber.receive(io.netty.handler.codec.mqtt.MqttSubAckMessage.class);
        if (ack.variableHeader().messageId() != 1 || !ack.payload().grantedQoSLevels().equals(List.of(0))) {
            throw new IOException("Netty 订阅未被接受");
        }
    }
}
