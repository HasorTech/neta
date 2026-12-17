/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.version;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.message.MqttConnAckMessage;
import net.hasor.neta.codec.net.mqtt.message.MqttConnectMessage;

/** 从 CONNECT 读取协议名和级别，按当前连接的版本编码 CONNACK。 */
public class MqttServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 13885);
        var soConfig = TcpProvider.newConfig();

        //
        ProtoInitializer initializer = ctx -> {
            // 每条连接从自己的 CONNECT 读取版本，回复 CONNACK 时自动沿用。
            ctx.addLast("mqtt", new MqttDuplex());
        };

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, p -> {
                if (!p.isSuccess()) {
                    System.err.println(p.getError());
                } else if (p.getData() instanceof MqttConnectMessage request) {
                    try {
                        var channel = (NetChannel) p.getSource();
                        var version = request.getVersion();
                        System.out.println("[服务端] 收到 CONNECT " + version.getProtocolName() + " level=" + version.getProtocolLevel() + " clientId=" + request.getClientId());

                        var ack = new MqttConnAckMessage();
                        System.out.println("[服务端] 发送 CONNACK " + ack.getReasonCode());
                        channel.sendData(ack);
                    } finally {
                        request.release();
                    }
                }
            });

            // 收到对端 EOF 后，释放这条连接，监听端口继续接收新连接。
            neta.subscribeEvent(p -> p.getEvent().getEventType() == SoInputCloseEvent.class, p -> p.getSource().close());

            var listener = neta.bind(address, initializer, soConfig);
            System.out.println("[服务端] 监听 " + listener.getLocalAddr() + "，按回车停止");
            System.in.read();
        }
    }
}
