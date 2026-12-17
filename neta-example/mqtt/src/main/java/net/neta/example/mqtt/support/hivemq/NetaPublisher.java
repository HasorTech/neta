/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.support.hivemq;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import com.hivemq.client.mqtt.MqttClient;
import com.hivemq.client.mqtt.MqttGlobalPublishFilter;
import com.hivemq.client.mqtt.datatypes.MqttQos;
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
 * Neta 发布一条温度消息。QoS 0 没有 PUBACK，直接看 HiveMQ 订阅者收到了什么。
 *
 * <pre>{@code
 * Neta                  Artemis                 HiveMQ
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

        // 先让 HiveMQ 订阅，避免错过这条非保留消息。
        var received = new ArrayBlockingQueue<String>(1);
        try (var broker = ArtemisMqttServer.start(); //
             var subscriber = subscribeWithHiveMq(broker.getAddress(), received::add); //
             NetManager neta = new NetManager()) {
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

            String result = received.poll(5, TimeUnit.SECONDS);
            if (!StringUtils.equals("room/temperature=23°C", result)) {
                throw new IOException("HiveMQ 收到意外结果 " + result);
            }
            System.out.println("[HiveMQ 收到] " + result);
            channel.sendData(new MqttDisconnectMessage()).get(5, TimeUnit.SECONDS);
        }
    }

    private static AutoCloseable subscribeWithHiveMq(InetSocketAddress broker, Consumer<String> received) {
        var client = MqttClient.builder()//
                .useMqttVersion3()//
                .identifier("hivemq-subscriber")//
                .serverHost(broker.getHostString())//
                .serverPort(broker.getPort()).buildBlocking();
        client.connect();

        try {
            client.toAsync().publishes(MqttGlobalPublishFilter.ALL, msg -> {
                received.accept(msg.getTopic() + "=" + new String(msg.getPayloadAsBytes(), UTF_8));
            });
            client.subscribeWith().topicFilter("room/temperature").qos(MqttQos.AT_MOST_ONCE).send();
            return client::disconnect;
        } catch (RuntimeException failure) {
            client.disconnect();
            throw failure;
        }
    }
}
