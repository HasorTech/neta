/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.advanced.codec;
import java.io.IOException;
import java.net.InetSocketAddress;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.net.mqtt.MqttDecoder;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.MqttEncoder;
import net.hasor.neta.codec.net.mqtt.MqttVersion;
import net.hasor.neta.codec.net.mqtt.message.MqttPublishMessage;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * 分别配置 MqttDuplex 的两个方向。8 字节上限只限制入站，出站可以加上温度单位。
 *
 * <pre>{@code
 *  8 bytes -> MqttDecoder(MQTT_5, 8) -> PUBLISH(t, 23)
 * 11 bytes <- MqttEncoder(MQTT_5)    <- PUBLISH(t, 23°C)
 * }</pre>
 */
public class DuplexConfigServer {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            int port = listen(neta);
            DuplexConfigClient.exchange(port);
        }
    }

    static int listen(NetManager neta) throws IOException {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = TcpProvider.newConfig();

        // 直接收发 PUBLISH，省略 CONNECT，两个方向都指定 MQTT 5。
        ProtoInitializer initializer = ctx -> {
            var decoder = new MqttDecoder(MqttVersion.MQTT_5, 8);
            var encoder = new MqttEncoder(MqttVersion.MQTT_5);
            ctx.nextDuplex("mqtt", new MqttDuplex(decoder, encoder));
        };

        //
        neta.subscribe(PlayLoad::isInbound, p -> {
            if (!p.isSuccess()) {
                System.err.println(p.getError());
            } else if (p.getData() instanceof MqttPublishMessage publish) {
                try {
                    String value = new String(publish.getPayload().asByteArray(), UTF_8);
                    System.out.println("[服务端] 收到 " + publish.getTopic() + "=" + value);

                    var reply = new MqttPublishMessage();
                    reply.setTopic(publish.getTopic());
                    reply.setPayload(ByteBuf.wrap((value + "°C").getBytes(UTF_8)));
                    var channel = (NetChannel) p.getSource();
                    channel.sendData(reply);
                } finally {
                    publish.release();
                }
            }
        });
        return neta.bind(address, initializer, soConfig).getListenPort();
    }
}
