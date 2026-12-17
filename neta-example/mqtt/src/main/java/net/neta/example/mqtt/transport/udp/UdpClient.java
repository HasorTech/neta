/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.transport.udp;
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
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.MqttQoS;
import net.hasor.neta.codec.net.mqtt.MqttVersion;
import net.hasor.neta.codec.net.mqtt.message.MqttPubAckMessage;
import net.hasor.neta.codec.net.mqtt.message.MqttPublishMessage;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * 本例约定每个数据报承载一条 MQTT 5 报文，不涉及 MQTT-SN 或可靠传输。
 *
 * <pre>{@code
 * UDP <-> MqttDuplex
 * client -> PUBLISH(7) -> server -> PUBACK(7) -> client
 * }</pre>
 */
public class UdpClient {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 11882);
        var soConfig = UdpProvider.newConfig();
        soConfig.setRcvPacketSize(65_535);

        //
        ProtoInitializer initializer = ctx -> {
            // 本例直接发送 PUBLISH，双方预先约定使用 MQTT 5。
            ctx.nextDuplex("mqtt", new MqttDuplex(MqttVersion.MQTT_5));
        };

        //
        try (NetManager neta = new NetManager()) {
            var replies = new ArrayBlockingQueue<String>(1);
            neta.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, p -> {
                if (!p.isSuccess()) {
                    System.err.println(p.getError());
                } else if (p.getData() instanceof MqttPubAckMessage ack) {
                    try {
                        replies.add("PUBACK " + ack.getPacketId() + " " + ack.getReasonCode());
                    } finally {
                        ack.release();
                    }
                }
            });

            //
            var channel = neta.connectSync(address, initializer, soConfig);

            var publish = new MqttPublishMessage(MqttQoS.AT_LEAST_ONCE);
            publish.setTopic("room/temperature");
            publish.setPacketId(7);
            String value = "23°C";
            publish.setPayload(ByteBuf.wrap(value.getBytes(UTF_8)));
            System.out.println("[客户端] 发送 PUBLISH " + publish.getPacketId() + " " + publish.getTopic() + "=" + value);
            channel.sendData(publish);

            String result = replies.poll(5, TimeUnit.SECONDS);
            if (!StringUtils.equals("PUBACK 7 SUCCESS", result)) {
                throw new IOException("收到意外结果 " + result);
            }
            System.out.println("[客户端] 收到 " + result);
        }
    }
}
