/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.read;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SoReadTimeoutException;
import net.hasor.neta.channel.transport.tcp.TcpProvider;

/**
 * 第一次等待期间对端写入一个字节。第二次没有新数据，等待超时。
 *
 * <pre>{@code
 * waitReceive -> peer writes A -> return
 * waitReceive -> silence       -> timeout
 * }</pre>
 */
public class WaitReceiveExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager();//
             ServerSocket server = startServer()) {

            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), pip -> {
            }, TcpProvider.newConfig());

            try (Socket peer = server.accept()) {
                var worker = Executors.newSingleThreadScheduledExecutor();
                try {
                    // 让对端稍后写入，主线程先进入等待。
                    var write = worker.schedule(() -> {
                        peer.getOutputStream().write('A');
                        return null;
                    }, 200, TimeUnit.MILLISECONDS);

                    // waitReceive 只等待新的读取通知，返回值不携带消息。
                    channel.waitReceive(5, TimeUnit.SECONDS);
                    write.get(5, TimeUnit.SECONDS);
                    System.out.println("等待返回，累计接收字节 = " + channel.getRcvBytes());

                    try {
                        channel.waitReceive(300, TimeUnit.MILLISECONDS);
                        throw new IOException("静默期间不应收到新数据");
                    } catch (SoReadTimeoutException error) {
                        System.out.println("再次等待超时 " + error.getMessage());
                    }
                } finally {
                    worker.shutdownNow();
                }
            }
        }
    }

    private static ServerSocket startServer() throws IOException {
        ServerSocket server = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(5000);
        return server;
    }
}