/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.status;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * B 先投递消息，再返回 Next 让 C 执行。Next 只控制调度，转交消息要调用 offerMessage。
 *
 * <pre>{@code
 * ping -> A -> B -> C -> echo:ping
 * }</pre>
 */
public class NextExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            neta.connectSync(listener.getLocalSocketAddress(), initializer(), TcpProvider.newConfig());
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);
                var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

                peer.getOutputStream().write("ping\n".getBytes(StandardCharsets.UTF_8));
                expect(replies, "echo:ping");
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .<String>nextDecoder("A", (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        String line = source.takeMessage();
                        System.out.println("[入站 A] " + line);
                        target.offerMessage(line);
                    }
                    return ProtoStatus.Next;
                })//
                .<String>nextDecoder("B", (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        String line = source.takeMessage();
                        target.offerMessage(line);
                        System.out.println("[入站 B] 已转交 " + line + "，返回 Next");
                    }
                    return ProtoStatus.Next;
                })//
                .nextDecoder("C", (context, source, target) -> {
                    while (source.hasMore()) {
                        String line = source.takeMessage();
                        System.out.println("[入站 C] 回复 " + line);
                        context.sendData("echo:" + line + "\n");
                    }
                    return ProtoStatus.Next;
                })//
                .config(pip);
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println("[对端] 收到 " + reply);
    }
}
