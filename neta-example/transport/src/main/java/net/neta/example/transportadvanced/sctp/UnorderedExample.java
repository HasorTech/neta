/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.sctp;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import com.sun.nio.sctp.MessageInfo;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.sctp.SctpMessage;
import net.hasor.neta.channel.transport.sctp.SctpProvider;

/**
 * 连续发送有序和允许无序的消息。核对接收端的标志，允许无序并不保证出现乱序。
 *
 * <pre>{@code
 * A -> unordered=false
 * B -> unordered=true
 * }</pre>
 */
public class UnorderedExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var config = SctpProvider.newConfig();
            var inbox = new LinkedBlockingQueue<String>();
            server.subscribe(PlayLoad::isInbound, payload -> {
                SctpMessage message = (SctpMessage) payload.getData();
                try {
                    ByteBuf data = message.content();
                    String text = data.readString(data.readableBytes(), StandardCharsets.US_ASCII);
                    inbox.offer(text + " unordered=" + message.getInfo().isUnordered());
                } finally {
                    message.release();
                }
            });
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config);
            NetChannel channel = client.connectSync(listener.getLocalAddr(), pip -> {
            }, config);

            send(channel, "A", false);
            send(channel, "B", true);

            var received = Arrays.asList(inbox.poll(5, TimeUnit.SECONDS), inbox.poll(5, TimeUnit.SECONDS));
            System.out.println("实际到达顺序 " + received);
            if (!received.contains("A unordered=false") || !received.contains("B unordered=true")) {
                throw new IOException("无序交付标志不符");
            }
        }
    }

    private static void send(NetChannel channel, String text, boolean unordered) throws Exception {
        MessageInfo info = MessageInfo.createOutgoing(null, 0).unordered(unordered);
        ByteBuf body = ByteBuf.wrap(text.getBytes(StandardCharsets.US_ASCII));
        channel.sendData(SctpMessage.of(info, body)).get(5, TimeUnit.SECONDS);
    }
}
