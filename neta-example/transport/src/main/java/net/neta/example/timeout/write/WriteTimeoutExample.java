/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.write;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SoWriteTimeoutException;
import net.hasor.neta.channel.transport.tcp.TcpProvider;

/**
 * 对端接入后始终不读，填满 TCP 窗口，让底层写操作超时。
 *
 * <pre>{@code
 * client -> full window -> stalled write -> SoWriteTimeoutException
 * }</pre>
 */
public class WriteTimeoutExample {
    public static void main(String[] args) throws Exception {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));//
             NetManager client = new NetManager()) {

            var config = TcpProvider.newConfig();
            config.setSoSndBuf(4096);
            config.setSoWriteTimeoutMs(300);
            server.setReceiveBufferSize(4096);

            var channel = client.connectSync(server.getLocalSocketAddress(), pip -> {
            }, config);
            try (Socket peer = server.accept()) {
                // 300 ms 是单次底层写的超时，5 秒只限制 main 等待结果的时间。
                channel.sendData(new byte[1024 * 1024]).get(5, TimeUnit.SECONDS);
                throw new IllegalStateException("写入没有阻塞，请检查系统 TCP 缓冲区大小");
            } catch (ExecutionException error) {
                if (!(error.getCause() instanceof SoWriteTimeoutException)) {
                    throw error;
                }
                System.out.println("写超时 " + error.getCause());
            }
        }
    }
}