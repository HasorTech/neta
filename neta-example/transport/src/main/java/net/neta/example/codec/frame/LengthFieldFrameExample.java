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
 * 每帧开头的 4 字节大端整数表示正文长度。解码后只留下正文。
 *
 * <pre>{@code
 * [3]ABC[3] -> length -> ABC (keep [3])
 * DEF       -> length -> DEF
 * }</pre>
 */
public class LengthFieldFrameExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            // 先发完整的第一帧和第二帧的长度，收到 ABC 后才补发第二帧正文。
            byte[] first = "ABC".getBytes(StandardCharsets.UTF_8);
            byte[] second = "DEF".getBytes(StandardCharsets.UTF_8);
            ByteBuffer packet = ByteBuffer.allocate(4 + first.length + 4);
            packet.putInt(first.length).put(first).putInt(second.length);
            peer.getOutputStream().write(packet.array());
            expect(replies, "ABC");

            peer.getOutputStream().write(second);
            expect(replies, "DEF");
        }
    }

    public static ProtoInitializer initializer() {
        // 长度字段从偏移 0 开始，占 4 字节。输出时去掉这 4 字节，正文上限为 128。
        return pip -> pip.nextDecoder("length", new LengthFieldBasedFrameHandler(0, ByteOrder.BIG_ENDIAN, 4, 4, 0, 128))//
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
