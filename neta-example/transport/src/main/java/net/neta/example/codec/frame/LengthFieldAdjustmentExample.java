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
 * 对照两种长度定义。长度包含自身的 2 字节时，减去 2 才是正文长度。
 *
 * <pre>{@code
 * [00 03][ABC] -> 3 + 0 -> ABC
 * [00 05][ABC] -> 5 - 2 -> ABC
 * }</pre>
 */
public class LengthFieldAdjustmentExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            exchange(neta, 3, 0);  // 长度只计正文
            exchange(neta, 5, -2); // 长度包含头部
        }
    }

    private static void exchange(NetManager neta, int length, int adjustment) throws IOException {
        try (Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(adjustment), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            byte[] body = "ABC".getBytes(StandardCharsets.UTF_8);
            ByteBuffer packet = ByteBuffer.allocate(2 + body.length);
            packet.putShort((short) length).put(body);
            peer.getOutputStream().write(packet.array());

            String reply = replies.readLine();
            if (!StringUtils.equals("ABC", reply)) {
                throw new IOException("expected ABC, received " + reply);
            }
            System.out.printf("length=%d, adjustment=%d -> %s%n", length, adjustment, reply);
        }
    }

    public static ProtoInitializer initializer(int adjustment) {
        return pip -> pip.nextDecoder("length", new LengthFieldBasedFrameHandler(0, ByteOrder.BIG_ENDIAN, 2, 2, adjustment, 128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextDecoder("reply", (context, source, target) -> {
                    while (source.hasMore()) {
                        context.sendData(source.takeMessage() + "\n");
                    }
                    return ProtoStatus.Next;
                });
    }
}
