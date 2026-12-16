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
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * B 取走 drop 后返回 Abort，本轮不再进入 C，也不追加出站处理。随后用同一连接发送 ping。
 *
 * <pre>{@code
 * drop -> A -> B (Abort)
 * ping -> A -> B -> C -> echo:ping
 * }</pre>
 */
public class AbortExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            var dropped = new ArrayBlockingQueue<String>(1);
            neta.connectSync(listener.getLocalSocketAddress(), initializer(dropped), TcpProvider.newConfig());
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);
                var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

                peer.getOutputStream().write("drop\n".getBytes(StandardCharsets.UTF_8));
                // 等 B 取走第一行才发第二行，避免两行在一次读取中到达。
                if (dropped.poll(5, TimeUnit.SECONDS) == null) {
                    throw new IOException("B 未处理 drop");
                }

                System.out.println("[对端] 在同一连接再次发送 ping");
                peer.getOutputStream().write("ping\n".getBytes(StandardCharsets.UTF_8));
                expect(replies, "echo:ping");
            }
        }
    }

    public static ProtoInitializer initializer(ArrayBlockingQueue<String> dropped) {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .<String, String>nextDuplex("A", (context, receive, rcvUp, rcvDown, sndUp, sndDown) -> {
                    var source = receive ? rcvUp : sndUp;
                    var target = receive ? rcvDown : sndDown;
                    while (source.hasMore() && target.hasSlot()) {
                        String line = source.takeMessage();
                        System.out.printf("[%s A] %s%n", receive ? "入站" : "出站", line.stripTrailing());
                        target.offerMessage(line);
                    }
                    return ProtoStatus.Next;
                })//
                .<String>nextDecoder("B", (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        String line = source.takeMessage();
                        if (StringUtils.equals("drop", line)) {
                            System.out.println("[入站 B] 已取走 " + line + "，返回 Abort");
                            dropped.offer(line);
                            return ProtoStatus.Abort;
                        }

                        System.out.println("[入站 B] 转交 " + line + "，返回 Next");
                        target.offerMessage(line);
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
