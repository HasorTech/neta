/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.keepalive;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;

/**
 * 启用操作系统 TCP 保活。对端内核自动应答探测，应用无需收发心跳。
 *
 * <pre>{@code
 * client TCP -> probe -> peer TCP
 * client TCP <- ACK   <- peer TCP
 * }</pre>
 */
public class TcpKeepAliveExample {
    public static void main(String[] args) throws Exception {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1")); //
             NetManager client = new NetManager()) {

            var config = TcpProvider.newConfig();
            config.setSoKeepAlive(true);
            config.setSoKeepIdleSec(2);
            config.setSoKeepIntervalSec(1);
            config.setSoKeepCount(3);

            var channel = client.connectSync(server.getLocalSocketAddress(), pip -> {
            }, config);
            try (Socket peer = server.accept()) {
                System.out.printf("TCP 保活配置：空闲 %d 秒，间隔 %d 秒，最多 %d 次%n", //
                        config.getSoKeepIdleSec(), config.getSoKeepIntervalSec(), config.getSoKeepCount());
                // 扩展选项取决于操作系统。查看探测包需抓取回环流量，通道计数只包含应用数据。
                Thread.sleep(4000);
                System.out.printf("应用层发送 %d 字节，接收 %d 字节%n", channel.getSndBytes(), channel.getRcvBytes());
            }
        }
    }
}
