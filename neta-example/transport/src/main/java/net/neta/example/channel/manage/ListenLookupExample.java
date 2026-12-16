/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.channel.manage;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;

/**
 * 按实际端口查找监听器。关闭监听器后，用同一端口再次查找。
 *
 * <pre>{@code
 * bind -> findListen(port) -> listener
 * close -> findListen(port) -> null
 * }</pre>
 */
public class ListenLookupExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, TcpProvider.newConfig());
            int port = listener.getListenPort();

            NetListen found = neta.findListen(port);
            System.out.println("端口 " + port + " 找到原监听器 = " + (found == listener));
            if (found != listener) {
                throw new IOException("没有找到原监听器");
            }

            listener.close().get(5, TimeUnit.SECONDS);
            NetListen afterClose = neta.findListen(port);
            System.out.println("关闭后查找结果 = " + afterClose);
            if (afterClose != null) {
                throw new IOException("监听器仍然存在");
            }
        }
    }
}
