/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.tls.tcp;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.message.*;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import static java.nio.charset.StandardCharsets.UTF_8;

/** 接收温度消息，使用收到的报文 ID 回复 PUBACK。 */
public class TlsTcpServer {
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
            neta.subscribe(PlayLoad::isInbound, p -> {
                if (!p.isSuccess()) {
                    System.err.println(p.getError());
                } else if (p.getData() instanceof MqttMessage message) {
                    try {
                        var channel = (NetChannel) p.getSource();
                        if (message instanceof MqttConnectMessage connect) {
                            System.out.println("[服务端] 收到 CONNECT " + connect.getVersion() + " clientId=" + connect.getClientId());
                            var ack = new MqttConnAckMessage();
                            System.out.println("[服务端] 发送 CONNACK " + ack.getReasonCode());
                            channel.sendData(ack);
                        } else if (message instanceof MqttPublishMessage publish) {
                            String value = new String(publish.getPayload().asByteArray(), UTF_8);
                            System.out.println("[服务端] 收到 PUBLISH " + publish.getPacketId() + " " + publish.getTopic() + "=" + value);
                            var ack = new MqttPubAckMessage();
                            ack.setPacketId(publish.getPacketId());
                            System.out.println("[服务端] 发送 PUBACK " + ack.getPacketId() + " " + ack.getReasonCode());
                            channel.sendData(ack);
                        } else if (message instanceof MqttDisconnectMessage) {
                            System.out.println("[服务端] 收到 DISCONNECT");
                        }
                    } finally {
                        message.release();
                    }
                }
            });

            // 收到对端 EOF 后，释放这条连接，监听端口继续接收新连接。
            neta.subscribeEvent(p -> {
                return p.getEvent().getEventType() == SoInputCloseEvent.class;
            }, p -> {
                p.getSource().close();
            });

            var listener = neta.bind(address, initializer, soConfig);
            System.out.println("[服务端] 监听 " + listener.getLocalAddr() + "，按回车停止");
            System.in.read();
        }
    }

    private static SslConfig createSslConfig() {
        var tls = new SslConfig();
        tls.setAuthType(SslAuthKeyType.PEM);
        tls.setPemCertChain("ssl/server.crt");
        tls.setPemPrivate("ssl/server.pem");
        return tls;
    }
}
