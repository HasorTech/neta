/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.timeout.connect;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.udt.UdtProvider;

/**
 * 本地 UDP 端口只收包，不回复 UDT 握手。连接超过配置的等待时间后失败。
 *
 * <pre>{@code
 * UDT -> handshake -> silent UDP port -> timeout
 * }</pre>
 */
public class ConnectTimeoutExample {
    public static void main(String[] args) throws Exception {
        var local = new InetSocketAddress("127.0.0.1", 0);
        try (DatagramSocket silent = new DatagramSocket(local); NetManager client = new NetManager()) {
            var config = UdtProvider.newConfig();
            config.setConnectTimeoutMs(500);

            try {
                client.connectSync(silent.getLocalSocketAddress(), pip -> {
                }, config);
                throw new IllegalStateException("静默端口不应完成 UDT 握手");
            } catch (SocketTimeoutException timeout) {
                System.out.println("连接超时 " + timeout);
            }
        }
    }
}
