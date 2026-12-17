/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.basic;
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
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * B 给普通消息加方括号。控制消息已经带括号，用 sendEncoded 跳过 B，仍由 A 补换行。
 *
 * <pre>{@code
 * B.sendData("ping")     TCP <- A <- B
 * B.sendEncoded("[ok]")  TCP <- A
 * }</pre>
 */
public class SendEncodedExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());

            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
            peer.getOutputStream().write("ping\n".getBytes(StandardCharsets.UTF_8));
            expect(replies, "[ping]");
            expect(replies, "[ok]");
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> pip.nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .<String>nextEncoder("A", (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        String frame = source.takeMessage();
                        System.out.println("[出站 A] 补换行 " + frame);
                        target.offerMessage(frame + "\n");
                    }
                    return ProtoStatus.Next;
                }).<String, String>nextDuplex("B", (context, source, target) -> {
                    while (source.hasMore()) {
                        context.sendData(source.takeMessage());
                        context.sendEncoded("[ok]");
                    }
                    return ProtoStatus.Next;
                }, (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        String text = source.takeMessage();
                        System.out.println("[出站 B] 加括号 " + text);
                        target.offerMessage("[" + text + "]");
                    }
                    return ProtoStatus.Next;
                });
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println("[对端] 收到 " + reply);
    }
}
