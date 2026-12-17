/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.support.hivemq;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import com.hivemq.client.mqtt.MqttClient;
import com.hivemq.client.mqtt.datatypes.MqttQos;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.MqttQoS;
import net.hasor.neta.codec.net.mqtt.MqttVersion;
import net.hasor.neta.codec.net.mqtt.message.*;
import net.neta.example.mqtt.support.ArtemisMqttServer;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Neta 订阅温度主题，等 Artemis 确认订阅后再让 HiveMQ 发布一条消息。
 *
 * <pre>{@code
 * Neta                  Artemis                 HiveMQ
 *   | --- CONNECT -------> |                       |
 *   | <-- CONNACK -------- |                       |
 *   | --- SUBSCRIBE -----> |                       |
 *   | <-- SUBACK --------- |                       |
 *   | <-- PUBLISH(23°C) -- | <-- PUBLISH(23°C) --- |
 * }</pre>
 */
public class NetaSubscriber {
    public static void main(String[] args) throws Exception {
        var soConfig = TcpProvider.newConfig();
        ProtoInitializer initializer = ctx -> {
            ctx.addLast("mqtt", new MqttDuplex());
        };

        try (var broker = ArtemisMqttServer.start();//
             NetManager neta = new NetManager()) {

            // neta.subscribe 只在本地接收解码后的报文。
            var inbox = new ArrayBlockingQueue<String>(3);
            neta.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, p -> {
                if (!p.isSuccess()) {
                    System.err.println(p.getError());
                } else if (p.getData() instanceof MqttMessage message) {
                    try {
                        if (message instanceof MqttConnAckMessage ack) {
                            inbox.add("CONNACK " + ack.getReasonCode());
                        } else if (message instanceof MqttSubAckMessage ack) {
                            inbox.add("SUBACK " + ack.getPacketId() + " " + ack.getReturnCodes());
                        } else if (message instanceof MqttPublishMessage publish) {
                            String value = new String(publish.getPayload().asByteArray(), UTF_8);
                            inbox.add(publish.getTopic() + "=" + value);
                        }
                    } finally {
                        message.release();
                    }
                }
            });

            var channel = neta.connectSync(broker.getAddress(), initializer, soConfig);
            var connect = new MqttConnectMessage();
            connect.setVersion(MqttVersion.MQTT_3_1_1);
            connect.setClientId("neta-subscriber");
            connect.setCleanSession(true);
            channel.sendData(connect);
            if (!StringUtils.equals("CONNACK SUCCESS", inbox.poll(5, TimeUnit.SECONDS))) {
                throw new IOException("MQTT 连接未被接受");
            }

            // 向 Broker 发送 SUBSCRIBE，才会收到这个主题的推送。
            var filter = new MqttSubscribeMessage.Entry();
            filter.setTopic("room/temperature");
            filter.setQos(MqttQoS.AT_MOST_ONCE);

            var subscribe = new MqttSubscribeMessage();
            subscribe.setPacketId(1);
            subscribe.getSubscriptions().add(filter);
            channel.sendData(subscribe);
            if (!StringUtils.equals("SUBACK 1 [0]", inbox.poll(5, TimeUnit.SECONDS))) {
                throw new IOException("订阅未被接受");
            }
            System.out.println("[Neta 已订阅] " + filter.getTopic());

            publishWithHiveMq(broker.getAddress());
            System.out.println("[HiveMQ 已发布] " + filter.getTopic());

            String result = inbox.poll(5, TimeUnit.SECONDS);
            if (!StringUtils.equals("room/temperature=23°C", result)) {
                throw new IOException("Neta 收到意外结果 " + result);
            }
            System.out.println("[Neta 收到] " + result);
            channel.sendData(new MqttDisconnectMessage()).get(5, TimeUnit.SECONDS);
        }
    }

    private static void publishWithHiveMq(InetSocketAddress broker) {
        var client = MqttClient.builder()//
                .useMqttVersion3()//
                .identifier("hivemq-publisher")//
                .serverHost(broker.getHostString())//
                .serverPort(broker.getPort())//
                .buildBlocking();
        client.connect();

        try {
            client.publishWith().topic("room/temperature")//
                    .qos(MqttQos.AT_MOST_ONCE)//
                    .payload("23°C".getBytes(UTF_8)).send();
        } finally {
            client.disconnect();
        }
    }
}
