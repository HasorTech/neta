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
 * 同样是 3 字节正文，长度字段的两个字节随字节序交换位置。
 *
 * <pre>{@code
 * BIG_ENDIAN    -> [00 03][ABC] -> ABC
 * LITTLE_ENDIAN -> [03 00][ABC] -> ABC
 * }</pre>
 */
public class LengthFieldByteOrderExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            exchange(neta, ByteOrder.BIG_ENDIAN);
            exchange(neta, ByteOrder.LITTLE_ENDIAN);
        }
    }

    private static void exchange(NetManager neta, ByteOrder order) throws IOException {
        try (Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(order), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            byte[] body = "ABC".getBytes(StandardCharsets.UTF_8);
            ByteBuffer packet = ByteBuffer.allocate(2 + body.length).order(order);
            packet.putShort((short) body.length).put(body);
            peer.getOutputStream().write(packet.array());

            String reply = replies.readLine();
            if (!StringUtils.equals("ABC", reply)) {
                throw new IOException("expected ABC, received " + reply);
            }
            System.out.printf("%s [%02X %02X] -> %s%n", order, packet.get(0), packet.get(1), reply);
        }
    }

    public static ProtoInitializer initializer(ByteOrder order) {
        return pip -> pip.nextDecoder("length", new LengthFieldBasedFrameHandler(0, order, 2, 2, 0, 128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextDecoder("reply", (context, source, target) -> {
                    while (source.hasMore()) {
                        context.sendData(source.takeMessage() + "\n");
                    }
                    return ProtoStatus.Next;
                });
    }
}
