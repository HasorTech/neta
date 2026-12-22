/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.sctp;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import com.sun.nio.sctp.MessageInfo;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.sctp.SctpMessage;
import net.hasor.neta.channel.transport.sctp.SctpProvider;

/**
 * 本例约定 PPID 1 表示文本，2 表示大端整数。同一串字节由接收方按协议标识解释。
 *
 * <pre>{@code
 * 31 32 -> PPID 1 -> text   -> 12
 * 31 32 -> PPID 2 -> uint16 -> 12594
 * }</pre>
 */
public class PayloadProtocolExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var config = SctpProvider.newConfig();
            var inbox = new LinkedBlockingQueue<String>();
            server.subscribe(PlayLoad::isInbound, payload -> {
                SctpMessage message = (SctpMessage) payload.getData();
                try {
                    ByteBuf data = message.content();
                    int protocol = message.getInfo().payloadProtocolID();
                    if (protocol == 1) {
                        inbox.offer("文本 " + data.readString(data.readableBytes(), StandardCharsets.US_ASCII));
                    } else if (protocol == 2) {
                        inbox.offer("整数 " + data.readUInt16());
                    }
                } finally {
                    message.release();
                }
            });
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config);
            NetChannel channel = client.connectSync(listener.getLocalAddr(), pip -> {
            }, config);

            for (int protocol : List.of(1, 2)) {
                MessageInfo info = MessageInfo.createOutgoing(null, 0).payloadProtocolID(protocol);
                channel.sendData(SctpMessage.of(info, ByteBuf.wrap(new byte[] { 0x31, 0x32 }))).get(5, TimeUnit.SECONDS);
                String result = inbox.poll(5, TimeUnit.SECONDS);
                System.out.println("PPID=" + protocol + " -> " + result);
                if (!StringUtils.equals(protocol == 1 ? "文本 12" : "整数 12594", result)) {
                    throw new IOException("PPID 解码不符");
                }
            }
        }
    }
}
