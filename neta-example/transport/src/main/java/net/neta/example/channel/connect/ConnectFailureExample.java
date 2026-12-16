/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.channel.connect;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.Socket;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;

/**
 * 用普通套接字占用本地端口但不监听，观察连接被拒绝时的异常。
 *
 * <pre>{@code
 * connectSync -> port without listener -> ConnectException
 * }</pre>
 */
public class ConnectFailureExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket socket = new Socket()) {
            socket.bind(new InetSocketAddress("127.0.0.1", 0));
            System.out.println("尝试连接 " + socket.getLocalSocketAddress());

            try {
                neta.connectSync(socket.getLocalSocketAddress(), pip -> {
                }, TcpProvider.newConfig());
                throw new IOException("未监听的端口不应连接成功");
            } catch (ConnectException error) {
                System.out.println("连接失败 " + error);
            }
        }
    }
}
