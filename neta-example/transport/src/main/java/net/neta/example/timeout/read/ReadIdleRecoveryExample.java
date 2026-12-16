/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.read;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SoReadTimeoutException;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 读空闲通知不会关闭 TCP 连接。让对端在通知后发回一个字节。
 *
 * <pre>{@code
 * peer -> silence -> idle -> A -> received
 * }</pre>
 */
public class ReadIdleRecoveryExample {
    public static void main(String[] args) throws Exception {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));//
             NetManager client = new NetManager()) {

            var config = TcpProvider.newConfig();
            config.setSoReadTimeoutMs(500);
            var channel = client.connectSync(server.getLocalSocketAddress(), pip -> {
                pip.addLast(new StringDuplex());
            }, config);

            try (Socket peer = server.accept()) {
                var idle = new ArrayBlockingQueue<Throwable>(1);
                var data = new ArrayBlockingQueue<String>(1);
                channel.subscribe(SubscribeMode.SYNC, message -> {
                    if (message.getError() instanceof SoReadTimeoutException) {
                        idle.offer(message.getError());
                    } else if (message.isInbound()) {
                        data.offer((String) message.getData());
                    }
                });

                System.out.println("读空闲 " + Objects.requireNonNull(idle.poll(4, TimeUnit.SECONDS)));
                peer.getOutputStream().write('A');
                System.out.println("恢复接收 " + Objects.requireNonNull(data.poll(4, TimeUnit.SECONDS)));
            }
        }
    }
}