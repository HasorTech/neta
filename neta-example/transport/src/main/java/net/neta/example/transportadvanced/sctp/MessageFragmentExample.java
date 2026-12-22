/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.sctp;
import java.io.IOException;
import java.net.InetSocketAddress;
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
 * 单条消息大于接收区。每次读取一段，直到 isComplete 为 true。这里观察应用读取，不推断网络分包。
 *
 * <pre>{@code
 * 4096 bytes -> read(1024) -> ... -> last part (complete=true)
 * }</pre>
 */
public class MessageFragmentExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var config = SctpProvider.newConfig();
            config.setSwapRcvBuf(1024);
            var inbox = new LinkedBlockingQueue<MessageInfo>();
            server.subscribe(PlayLoad::isInbound, payload -> {
                SctpMessage message = (SctpMessage) payload.getData();
                try {
                    inbox.offer(message.getInfo());
                } finally {
                    message.release();
                }
            });
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config);
            NetChannel channel = client.connectSync(listener.getLocalAddr(), pip -> {
            }, config);

            channel.sendData(SctpMessage.of(MessageInfo.createOutgoing(null, 0), ByteBuf.wrap(new byte[4096]))).get(5, TimeUnit.SECONDS);
            int total = 0;
            int parts = 0;
            while (true) {
                MessageInfo part = inbox.poll(5, TimeUnit.SECONDS);
                if (part == null) {
                    throw new IOException("未收到末段");
                }
                System.out.printf("本段 %d 字节 complete=%s%n", part.bytes(), part.isComplete());
                total += part.bytes();
                parts++;
                if (part.isComplete()) {
                    break;
                }
            }
            System.out.printf("一条消息分 %d 次读完，共 %d 字节%n", parts, total);
            if (total != 4096 || parts < 2) {
                throw new IOException("未观察到完整的分段读取");
            }
        }
    }
}
