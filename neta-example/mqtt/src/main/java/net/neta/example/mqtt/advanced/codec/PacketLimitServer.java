/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.advanced.codec;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.net.mqtt.MqttDecoder;
import net.hasor.neta.codec.net.mqtt.MqttException;
import net.hasor.neta.codec.net.mqtt.MqttReasonCode;

/**
 * 只发报文头，剩余长度 5 加上头部 2 字节，已经超过 6 字节上限。
 *
 * <pre>{@code
 * 30 05 -> MqttDecoder(6) -> PACKET_TOO_LARGE
 * }</pre>
 */
public class PacketLimitServer {
    private final ArrayBlockingQueue<MqttReasonCode> errors = new ArrayBlockingQueue<>(1);

    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            var server = new PacketLimitServer();
            int port = server.listen(neta);
            PacketLimitClient.send(port);
            server.check();
        }
    }

    int listen(NetManager neta) throws IOException {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = TcpProvider.newConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.nextDecoder("mqtt", new MqttDecoder(6));
        };

        //
        neta.subscribe(PlayLoad::isInbound, p -> {
            if (p.getError() instanceof MqttException error) {
                this.errors.offer(error.getReasonCode());
                // 解码器报告错误，示例在这里主动关闭连接，不再等待剩余字节。
                System.out.println("[服务端] " + error.getReasonCode() + "，关闭连接");
                p.getSource().close();
            }
        });

        return neta.bind(address, initializer, soConfig).getListenPort();
    }

    void check() throws Exception {
        var reason = this.errors.poll(5, TimeUnit.SECONDS);
        if (reason != MqttReasonCode.PACKET_TOO_LARGE) {
            throw new IOException("未收到超长报文错误 " + reason);
        }
    }
}
