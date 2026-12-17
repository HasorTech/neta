/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.support.netty;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.*;
import io.netty.util.ReferenceCountUtil;

/** Socket 连接 Artemis，Netty 在同一会话中编解码 MQTT 3.1.1。 */
final class NettyMqttClient implements AutoCloseable {
    private final Socket          socket = new Socket();
    private final EmbeddedChannel codec  = new EmbeddedChannel(new MqttDecoder(), MqttEncoder.INSTANCE);

    public NettyMqttClient(InetSocketAddress address) throws IOException {
        try {
            this.socket.connect(address, 5000);
            this.socket.setSoTimeout(5000);
            send(MqttMessageBuilders.connect()//
                    .protocolVersion(MqttVersion.MQTT_3_1_1)//
                    .clientId("netty-peer")//
                    .cleanSession(true).build());

            var ack = receive(MqttConnAckMessage.class);
            if (ack.variableHeader().connectReturnCode() != MqttConnectReturnCode.CONNECTION_ACCEPTED) {
                throw new IOException("Netty 连接未被接受 " + ack.variableHeader().connectReturnCode());
            }
        } catch (IOException | RuntimeException failure) {
            this.codec.finishAndReleaseAll();
            this.socket.close();
            throw failure;
        }
    }

    public void send(MqttMessage message) throws IOException {
        this.codec.writeOutbound(message);
        ByteBuf data = this.codec.readOutbound();
        try {
            this.socket.getOutputStream().write(ByteBufUtil.getBytes(data));
        } finally {
            data.release();
        }
    }

    /** 一次 TCP 读取可能只有半条消息，也可能解出多条消息，先取已解码的报文。 */
    public <T extends MqttMessage> T receive(Class<T> type) throws IOException {
        MqttMessage message;
        while ((message = this.codec.readInbound()) == null) {
            byte[] bytes = new byte[4096];
            int count = this.socket.getInputStream().read(bytes);
            if (count < 0) {
                throw new EOFException("等待 " + type.getSimpleName() + " 时连接已关闭");
            }
            this.codec.writeInbound(Unpooled.wrappedBuffer(bytes, 0, count));
        }

        if (!message.decoderResult().isSuccess()) {
            var cause = message.decoderResult().cause();
            ReferenceCountUtil.release(message);
            throw new IOException("MQTT 解码失败", cause);
        }

        if (!type.isInstance(message)) {
            ReferenceCountUtil.release(message);
            throw new IOException("期望 " + type.getSimpleName() + "，收到 " + message.getClass().getSimpleName());
        }
        return type.cast(message);
    }

    @Override
    public void close() throws IOException {
        try (var transport = this.socket) {
            send(MqttMessage.DISCONNECT);
        } finally {
            this.codec.finishAndReleaseAll();
        }
    }
}
