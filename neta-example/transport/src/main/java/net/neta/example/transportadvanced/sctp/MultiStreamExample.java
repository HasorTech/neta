/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.sctp;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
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
 * 在同一 SCTP 关联上交错使用流 0 和流 1。服务端按实际收到的流号回包，客户端核对回包流号。
 *
 * <pre>{@code
 * 0:A1 -> stream 0 -> 0:A1
 * 1:B1 -> stream 1 -> 1:B1
 * 0:A2 -> stream 0 -> 0:A2
 * }</pre>
 */
public class MultiStreamExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            NetListen listener = startServer(server);
            NetChannel channel = client.connectSync(listener.getLocalAddr(), pip -> {
            }, SctpProvider.newConfig());
            var replies = new LinkedBlockingQueue<String>();
            channel.subscribe(PlayLoad::isInbound, payload -> {
                SctpMessage message = (SctpMessage) payload.getData();
                try {
                    ByteBuf data = message.getByteBuf();
                    String text = data.readString(data.readableBytes(), StandardCharsets.UTF_8);
                    replies.offer(message.getInfo().streamNumber() + ":" + text);
                } finally {
                    message.release();
                }
            });

            send(channel, 0, "A1");
            send(channel, 1, "B1");
            send(channel, 0, "A2");

            // 只比较同一流里的先后顺序。
            var first = new ArrayList<String>();
            var second = new ArrayList<String>();
            for (int i = 0; i < 3; i++) {
                String reply = replies.poll(5, TimeUnit.SECONDS);
                System.out.println("[回包] " + reply);
                if (reply == null) {
                    throw new IOException("missing SCTP reply");
                }

                if (reply.startsWith("0:")) {
                    first.add(reply);
                } else {
                    second.add(reply);
                }
            }

            if (!first.equals(List.of("0:A1", "0:A2")) || !second.equals(List.of("1:B1"))) {
                throw new IOException("unexpected streams " + first + second);
            }
        }
    }

    private static NetListen startServer(NetManager server) throws IOException {
        server.subscribe(PlayLoad::isInbound, payload -> {
            SctpMessage message = (SctpMessage) payload.getData();
            try {
                NetChannel channel = (NetChannel) payload.getSource();
                int stream = message.getInfo().streamNumber();
                ByteBuf data = message.getByteBuf();
                send(channel, stream, data.readString(data.readableBytes(), StandardCharsets.UTF_8));
            } finally {
                message.release();
            }
        });
        return server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
        }, SctpProvider.newConfig());
    }

    private static void send(NetChannel channel, int stream, String text) {
        var info = MessageInfo.createOutgoing(null, stream);
        ByteBuf data = ByteBuf.wrap(text.getBytes(StandardCharsets.UTF_8));
        channel.sendData(SctpMessage.of(info, data));
    }
}
