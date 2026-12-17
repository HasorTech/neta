/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.version;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.MqttVersion;
import net.hasor.neta.codec.net.mqtt.message.MqttConnAckMessage;
import net.hasor.neta.codec.net.mqtt.message.MqttConnectMessage;

/**
 * MQTT 3.1.1 的 CONNECT 携带协议名和级别，服务端按解码出的版本回复。
 *
 * <pre>{@code
 * client -> CONNECT(MQTT, level=4) -> server -> CONNACK -> client
 * }</pre>
 */
public class Mqtt311Client {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 13885);
        var soConfig = TcpProvider.newConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast("mqtt", new MqttDuplex());
        };

        //
        try (NetManager neta = new NetManager()) {
            var replies = new ArrayBlockingQueue<String>(1);
            neta.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, p -> {
                if (!p.isSuccess()) {
                    System.err.println(p.getError());
                } else if (p.getData() instanceof MqttConnAckMessage ack) {
                    try {
                        replies.add("CONNACK " + ack.getReasonCode());
                    } finally {
                        ack.release();
                    }
                }
            });

            //
            var channel = neta.connectSync(address, initializer, soConfig);

            var connect = new MqttConnectMessage();
            connect.setVersion(MqttVersion.MQTT_3_1_1);
            connect.setClientId("sensor01");
            connect.setCleanSession(true);
            System.out.println("[客户端] 发送 CONNECT " + connect.getVersion() + " clientId=" + connect.getClientId());
            channel.sendData(connect);

            String result = replies.poll(5, TimeUnit.SECONDS);
            if (result == null) {
                throw new IOException("等待 " + address + " 的 CONNACK 超时");
            }
            if (!StringUtils.equals("CONNACK SUCCESS", result)) {
                throw new IOException("收到意外结果 " + result);
            }
            System.out.println("[客户端] 收到 " + result);
            channel.close().get(5, TimeUnit.SECONDS);
        }
    }
}
