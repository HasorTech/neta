/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.advanced.codec;
import java.net.SocketAddress;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.net.mqtt.MqttEncoder;
import net.hasor.neta.codec.net.mqtt.message.MqttPublishMessage;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * 只装出站编码器。对端直接读取 MQTT 3.1.1 的一条 QoS 0 报文。
 *
 * <pre>{@code
 * PUBLISH(t, 23) -> MqttEncoder -> 30 05 00 01 74 32 33
 *                                  |  |  |     |  |
 *                                  |  |  |     t  23
 *                                  |  |  topic length
 *                                  |  remaining length
 *                                  header
 * }</pre>
 */
public class PublishEncoderClient {
    public static void main(String[] args) throws Exception {
        try (var peer = PublishEncoderServer.listen(); NetManager neta = new NetManager()) {
            send(neta, peer.getLocalSocketAddress());
            PublishEncoderServer.check(peer);
        }
    }

    static void send(NetManager neta, SocketAddress address) throws Exception {
        var soConfig = TcpProvider.newConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.nextEncoder("mqtt", new MqttEncoder());
        };

        //
        var channel = neta.connectSync(address, initializer, soConfig);

        var publish = new MqttPublishMessage();
        publish.setTopic("t");
        publish.setPayload(ByteBuf.wrap("23".getBytes(UTF_8)));
        channel.sendData(publish).get(5, TimeUnit.SECONDS);
        channel.shutdownOutput().get(5, TimeUnit.SECONDS);
    }
}
