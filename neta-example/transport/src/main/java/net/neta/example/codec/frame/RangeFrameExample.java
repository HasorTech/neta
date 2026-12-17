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
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LimitFrameHandler;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 每块至少 3 字节，最多 5 字节。首行剩下的 FG 留到下一行一起交付。
 *
 * <pre>{@code
 * ABCDEFG -> limit(3, 5) -> ABCDE (keep FG)
 * H       -> limit(3, 5) -> FGH
 * }</pre>
 */
public class RangeFrameExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            peer.getOutputStream().write("ABCDEFG\n".getBytes(StandardCharsets.UTF_8));
            expect(replies, "ABCDE");

            peer.getOutputStream().write("H\n".getBytes(StandardCharsets.UTF_8));
            expect(replies, "FGH");
        }
    }

    public static ProtoInitializer initializer() {
        // 先按行提供两批确定的输入，避免 TCP 分段影响每批的字节数。
        return pip -> pip.nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDecoder("range", new LimitFrameHandler(3, 5))//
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
