/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.udt;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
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
 * 用 UdtMessage 指定交付顺序。接收端直接读取 ordered，观察标志与正文的对应关系。
 *
 * <pre>{@code
 * A -> ordered=true
 * B -> ordered=false
 * }</pre>
 */
public class UdtMessageExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var config = UdtProvider.newConfig();
            config.setMessageMode(true);
            var inbox = new LinkedBlockingQueue<String>();
            server.subscribe(PlayLoad::isInbound, payload -> {
                UdtMessage message = (UdtMessage) payload.getData();
                try {
                    ByteBuf data = message.content();
                    String text = data.readString(data.readableBytes(), StandardCharsets.US_ASCII);
                    inbox.offer(text + " ordered=" + message.isOrdered());
                } finally {
                    message.release();
                }
            });
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config);
            NetChannel channel = client.connectSync(listener.getLocalAddr(), pip -> {
            }, config);

            for (boolean ordered : List.of(true, false)) {
                String text = ordered ? "A" : "B";
                ByteBuf body = ByteBuf.wrap(text.getBytes(StandardCharsets.US_ASCII));
                channel.sendData(UdtMessage.of(body, ordered)).get(5, TimeUnit.SECONDS);
                String result = inbox.poll(5, TimeUnit.SECONDS);
                System.out.println("[接收] " + result);
                if (!StringUtils.equals(text + " ordered=" + ordered, result)) {
                    throw new IOException("有序交付标志不符");
                }
            }
        }
    }
}
