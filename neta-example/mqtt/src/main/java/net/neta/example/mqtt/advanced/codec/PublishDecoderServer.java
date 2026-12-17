/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.advanced.codec;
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
import net.hasor.neta.codec.net.mqtt.MqttDecoder;
import net.hasor.neta.codec.net.mqtt.message.MqttPublishMessage;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * 只装入站解码器。对端写入原始字节，服务端读取解码后的主题和载荷。
 *
 * <pre>{@code
 * 30 05 00 01 74 32 33 -> MqttDecoder -> PUBLISH(t, 23)
 * }</pre>
 */
public class PublishDecoderServer {
    private final ArrayBlockingQueue<String> replies = new ArrayBlockingQueue<>(1);

    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            var server = new PublishDecoderServer();
            int port = server.listen(neta);
            PublishDecoderClient.send(port);
            server.check();
        }
    }

    int listen(NetManager neta) throws IOException {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = TcpProvider.newConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.nextDecoder("mqtt", new MqttDecoder());
        };

        //
        neta.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, p -> {
            if (!p.isSuccess()) {
                System.err.println(p.getError());
            } else if (p.getData() instanceof MqttPublishMessage publish) {
                try {
                    String value = new String(publish.getPayload().asByteArray(), UTF_8);
                    this.replies.add(publish.getTopic() + "=" + value);
                } finally {
                    publish.release();
                }
            }
        });

        return neta.bind(address, initializer, soConfig).getListenPort();
    }

    void check() throws Exception {
        String result = this.replies.poll(5, TimeUnit.SECONDS);
        if (!StringUtils.equals("t=23", result)) {
            throw new IOException("收到意外结果 " + result);
        }
        System.out.println(result);
    }
}
