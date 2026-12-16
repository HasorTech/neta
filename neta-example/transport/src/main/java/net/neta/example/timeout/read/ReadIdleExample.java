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
import net.hasor.neta.channel.transport.tcp.TcpProvider;

/**
 * 对端始终不发数据，观察同一条 TCP 连接连续两次读空闲通知。
 *
 * <pre>{@code
 * peer -> silence -> idle -> silence -> idle
 * }</pre>
 */
public class ReadIdleExample {
    public static void main(String[] args) throws Exception {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));//
             NetManager client = new NetManager()) {

            var config = TcpProvider.newConfig();
            config.setSoReadTimeoutMs(500);
            var channel = client.connectSync(server.getLocalSocketAddress(), pip -> {
            }, config);

            try (Socket peer = server.accept()) {
                var idle = new ArrayBlockingQueue<Throwable>(2);
                channel.subscribe(message -> {
                    return message.getError() instanceof SoReadTimeoutException;
                }, message -> {
                    idle.offer(message.getError());
                });

                // 只配置一次，持续静默时会反复收到通知。
                for (int i = 1; i <= 2; i++) {
                    var error = Objects.requireNonNull(idle.poll(4, TimeUnit.SECONDS), "等待通知超时");
                    System.out.printf("第 %d 次读空闲 %s%n", i, error);
                }
            }
        }
    }
}