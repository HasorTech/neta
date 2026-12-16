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
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 同一条连接发送两次 ping。每个出站节点追加自己的名字，对端直接看到经过的节点。
 * channel 从尾部 C 开始，B 收到请求后用 context 回复，从 B 自己开始。
 *
 * <pre>{@code
 * channel.sendData  TCP <- A <- B <- C
 * B.sendData        TCP <- A <- B
 * }</pre>
 */
public class SendDataExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);

            NetChannel channel = neta.connectSync(listener.getLocalSocketAddress(), initializer(), TcpProvider.newConfig());
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);
                var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

                System.out.println("[应用] channel.sendData");
                channel.sendData("ping").get(5, TimeUnit.SECONDS);
                expect(replies, "ping | C | B | A");

                peer.getOutputStream().write("ping\n".getBytes(StandardCharsets.UTF_8));
                expect(replies, "ping | B | A");
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextEncoder("A", append("A", "\n"))//
                .<String, String>nextDuplex("B", (context, source, target) -> {
                    while (source.hasMore()) {
                        System.out.println("[节点 B] context.sendData");
                        context.sendData(source.takeMessage());
                    }
                    return ProtoStatus.Next;
                }, append("B", ""))//
                .nextEncoder("C", append("C", ""))//
                .config(pip);
    }

    private static ProtoHandler<String, String> append(String name, String suffix) {
        return (context, source, target) -> {
            while (source.hasMore() && target.hasSlot()) {
                target.offerMessage(source.takeMessage() + " | " + name + suffix);
            }
            return ProtoStatus.Next;
        };
    }

    private static void expect(BufferedReader replies, String expected) throws IOException {
        String reply = replies.readLine();
        if (!StringUtils.equals(expected, reply)) {
            throw new IOException("expected " + expected + ", received " + reply);
        }
        System.out.println("[对端] 收到 " + reply);
    }
}
