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

/**
 * 同一批消息同时交给同步和异步订阅。对照触发线程与回调线程，只比较每个订阅自己的顺序。
 *
 * <pre>{@code
 * 1 2 3 -> pipeline --+--> SYNC  -> 1 2 3
 *                    +--> ASYNC -> 1 2 3
 * }</pre>
 */
public class SubscribeModeExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), textLines(), TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                var sync = new LinkedBlockingQueue<String>();
                var async = new LinkedBlockingQueue<String>();
                channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, message -> {
                    print("SYNC", message.getData());
                    sync.offer((String) message.getData());
                });
                channel.subscribe(PlayLoad::isInbound, SubscribeMode.ASYNC, message -> {
                    print("ASYNC", message.getData());
                    async.offer((String) message.getData());
                });

                peer.getOutputStream().write("1\n2\n3\n".getBytes(StandardCharsets.UTF_8));
                for (String line : List.of("1", "2", "3")) {
                    if (!StringUtils.equals(line, sync.poll(5, TimeUnit.SECONDS)) || !StringUtils.equals(line, async.poll(5, TimeUnit.SECONDS))) {
                        throw new IOException("订阅顺序异常");
                    }
                }
            }
        }
    }

    private static ProtoInitializer textLines() {
        return ProtoHelper.standard()//
                .nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDuplex("text", new StringDuplex(StandardCharsets.UTF_8))//
                .nextDecoder("trace", (context, source, target) -> {
                    while (source.hasMore() && target.hasSlot()) {
                        String line = source.takeMessage();
                        print("pipeline", line);
                        target.offerMessage(line);
                    }
                    return ProtoStatus.Next;
                }).build();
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
