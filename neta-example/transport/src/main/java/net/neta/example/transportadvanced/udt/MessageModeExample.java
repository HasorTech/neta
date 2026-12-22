/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.udt;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.udt.UdtMessage;
import net.hasor.neta.channel.transport.udt.UdtProvider;

/**
 * 一次写入 4096 字节，超过单个 UDT 数据包。比较接收回调的次数与长度。
 *
 * <pre>{@code
 * 4096 -> stream  -> chunks totaling 4096
 * 4096 -> message -> one message of 4096
 * }</pre>
 */
public class MessageModeExample {
    public static void main(String[] args) throws Exception {
        send(false);
        send(true);
    }

    private static void send(boolean messageMode) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var config = UdtProvider.newConfig();
            config.setMessageMode(messageMode);
            var inbox = new LinkedBlockingQueue<String>();
            server.subscribe(PlayLoad::isInbound, payload -> {
                Object item = payload.getData();
                ByteBuf data = messageMode ? ((UdtMessage) item).content() : (ByteBuf) item;
                try {
                    String text = data.readString(data.readableBytes(), StandardCharsets.US_ASCII);
                    System.out.println((messageMode ? "[消息] " : "[字节流] ") + text.length() + " 字节");
                    inbox.offer(text);
                } finally {
                    data.release();
                }
            });
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config);
            NetChannel channel = client.connectSync(listener.getLocalAddr(), pip -> {
            }, config);
            String text = "ABCD".repeat(1024);
            ByteBuf body = ByteBuf.wrap(text.getBytes(StandardCharsets.US_ASCII));
            channel.sendData(messageMode ? UdtMessage.of(body, true) : body).get(5, TimeUnit.SECONDS);

            StringBuilder received = new StringBuilder();
            while (received.length() < text.length()) {
                String part = inbox.poll(5, TimeUnit.SECONDS);
                if (part == null || (messageMode && part.length() != text.length())) {
                    throw new IOException("UDT 消息不完整");
                }
                received.append(part);
            }
            if (!StringUtils.equals(text, received.toString())) {
                throw new IOException("字节序列不符");
            }
        }
    }
}
