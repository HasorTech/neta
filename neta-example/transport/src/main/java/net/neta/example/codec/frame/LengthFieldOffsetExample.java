/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.codec.frame;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LengthFieldBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 长度字段前有 2 字节魔数。读取长度时跳过魔数，交付正文时剥离整个头部。
 *
 * <pre>{@code
 * [CA FE][00 03][ABC] -> ABC
 *  magic  length body
 * }</pre>
 */
public class LengthFieldOffsetExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            byte[] body = "ABC".getBytes(StandardCharsets.UTF_8);
            ByteBuffer packet = ByteBuffer.allocate(4 + body.length);
            packet.putShort((short) 0xCAFE).putShort((short) body.length).put(body);
            peer.getOutputStream().write(packet.array());
            expect(replies, "ABC");
        }
    }

    public static ProtoInitializer initializer() {
        // offset=2 定位长度字段，strip=4 去掉魔数和长度字段。
        return pip -> pip.nextDecoder("length", new LengthFieldBasedFrameHandler(2, ByteOrder.BIG_ENDIAN, 2, 4, 0, 128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextDecoder("reply", (context, source, target) -> {
                    while (source.hasMore()) {
                        context.sendData(source.takeMessage() + "\n");
                    }
                    return ProtoStatus.Next;
                });
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println(reply);
    }
}
