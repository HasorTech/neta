/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.pipeline.basic;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 建立连接后只调用一次 flush()，全程不调用 sendData()。
 * heartbeat 编码器在输入队列为空时生成 PING，对端读到的内容来自这个节点。
 *
 * <pre>{@code
 * channel.flush() -> heartbeat (empty input) -> PING -> text -> peer
 * }</pre>
 */
public class FlushExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), initializer(), TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                var replies = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));

                System.out.println("[发送端] 调用 channel.flush()");
                channel.flush().get(5, TimeUnit.SECONDS);
                expect("PING", replies.readLine());
            }
        }
    }

    public static ProtoInitializer initializer() {
        return pip -> pip.nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .<String>nextEncoder("heartbeat", (context, source, target) -> {
                    System.out.println("[heartbeat] 输入消息数 = " + source.queueSize());
                    if (!source.hasMore() && target.offerMessage("PING\n")) {
                        System.out.println("[heartbeat] 生成 PING，交给 text 编码");
                    }
                    return ProtoStatus.Next;
                });
    }

    private static void expect(String expected, String actual) throws IOException {
        System.out.println("[对端] 收到 " + actual);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
    }

    private static ServerSocket startServer() throws IOException {
        ServerSocket server = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(5000);
        return server;
    }
}
