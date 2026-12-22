/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.channel.subscribe;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/** 工作线程解码后按注册顺序执行同一连接的两个订阅回调。 */
public class AsyncSubscriptionExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), textLines(), TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                var first = new LinkedBlockingQueue<String>();
                var second = new LinkedBlockingQueue<String>();
                channel.subscribe(PlayLoad::isInbound, message -> {
                    print("first", message.getData());
                    first.offer((String) message.getData());
                });
                channel.subscribe(PlayLoad::isInbound, message -> {
                    print("second", message.getData());
                    second.offer((String) message.getData());
                });

                peer.getOutputStream().write("1\n2\n3\n".getBytes(StandardCharsets.UTF_8));
                for (String line : List.of("1", "2", "3")) {
                    if (!StringUtils.equals(line, first.poll(5, TimeUnit.SECONDS)) || !StringUtils.equals(line, second.poll(5, TimeUnit.SECONDS))) {
                        throw new IOException("订阅顺序异常");
                    }
                }
            }
        }
    }

    private static ProtoInitializer textLines() {
        return pip -> pip.nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextDecoder("trace", (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        String line = source.takeMessage();
                        print("pipeline", line);
                        target.offerMessage(line);
                    }
                    return ProtoStatus.Next;
                });
    }

    private static void print(String step, Object data) {
        System.out.printf("%-8s  %s  %s%n", step, data, Thread.currentThread().getName());
    }

    private static ServerSocket startServer() throws IOException {
        ServerSocket server = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(5000);
        return server;
    }
}
