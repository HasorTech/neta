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
 * A 把一行拆成三个单词。B 每次只取一个，队列里还有单词就立即重进 B，全部处理完再交给 C。
 *
 * <pre>{@code
 * one two three -> A -> B(one) -> B(two) -> B(three) -> C
 *                       Retry     Retry     Next
 * }</pre>
 */
public class RetryExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            neta.connectSync(listener.getLocalSocketAddress(), initializer(), TcpProvider.newConfig());
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);
                var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

                peer.getOutputStream().write("one two three\n".getBytes(StandardCharsets.UTF_8));
                expect(replies, "echo:one");
                expect(replies, "echo:two");
                expect(replies, "echo:three");
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .<String>nextDecoder("A", (context, source, target) -> {
                    if (source.hasMore()) {
                        String line = source.takeMessage();
                        System.out.println("[入站 A] 拆分 " + line);
                        target.offerMessage(StringUtils.split(line));
                    }
                    return ProtoStatus.Next;
                })//
                .<String>nextDecoder("B", (context, source, target) -> {
                    if (!source.hasMore() || !target.hasSlot()) {
                        return ProtoStatus.Next;
                    }

                    // Retry 会立即重进当前节点。每轮必须取得进展，不能用来等待下游腾出槽位。
                    String word = source.takeMessage();
                    target.offerMessage(word);
                    ProtoStatus status = source.hasMore() && target.hasSlot() ? ProtoStatus.Retry : ProtoStatus.Next;
                    System.out.printf("[入站 B] 取出 %s，剩余 %s，返回 %s%n", word, source.peekMessage(-1), status);
                    return status;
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
