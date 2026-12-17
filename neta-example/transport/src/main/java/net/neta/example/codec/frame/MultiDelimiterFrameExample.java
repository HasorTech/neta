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
import net.hasor.neta.codec.DelimiterBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 竖线和连续两个分号都能结束一帧。单独的分号仍属于正文。
 *
 * <pre>{@code
 * ABC|DEF;;G;H| -> delimiter("|", ";;") -> ABC, DEF, G;H
 * }</pre>
 */
public class MultiDelimiterFrameExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            peer.getOutputStream().write("ABC|DEF;;G;H|".getBytes(StandardCharsets.UTF_8));
            expect(replies, "ABC");
            expect(replies, "DEF");
            expect(replies, "G;H");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> pip.nextDecoder("delimiter", new DelimiterBasedFrameHandler(128, //
                        "|".getBytes(StandardCharsets.UTF_8), ";;".getBytes(StandardCharsets.UTF_8)))//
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
