/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.tls.udp;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.udp.UdpProvider;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.MqttVersion;
import net.hasor.neta.codec.net.mqtt.message.MqttPubAckMessage;
import net.hasor.neta.codec.net.mqtt.message.MqttPublishMessage;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslProtocol;
import static java.nio.charset.StandardCharsets.UTF_8;

/** 接收温度消息，使用收到的报文 ID 回复 PUBACK。 */
public class DtlsServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 12882);
        var soConfig = UdpProvider.newConfig();
        soConfig.setRcvPacketSize(65_535);
        var tls = createSslConfig();

        //
        ProtoInitializer initializer = ctx -> {
            // 本例直接发送 PUBLISH，双方预先约定使用 MQTT 5。
            ctx.nextDuplex("dtls", new SslDuplex(tls))//
                    .nextDuplex("mqtt", new MqttDuplex(MqttVersion.MQTT_5));
        };

        //
        try (NetManager neta = new NetManager()) {
            neta.subscribe(PlayLoad::isInbound, p -> {
                if (!p.isSuccess()) {
                    System.err.println(p.getError());
                } else if (p.getData() instanceof MqttPublishMessage publish) {
                    try {
                        var channel = (NetChannel) p.getSource();
                        String value = new String(publish.getPayload().asByteArray(), UTF_8);
                        System.out.println("[服务端] 收到 PUBLISH " + publish.getPacketId() + " " + publish.getTopic() + "=" + value);
                        var ack = new MqttPubAckMessage();
                        ack.setPacketId(publish.getPacketId());
                        System.out.println("[服务端] 发送 PUBACK " + ack.getPacketId() + " " + ack.getReasonCode());
                        channel.sendData(ack);
                    } finally {
                        publish.release();
                    }
                }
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
        tls.setProtocols(new String[] { SslProtocol.DTLS_v1_2 });
        return tls;
    }
}
