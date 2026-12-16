/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.channel.attribute;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;

/**
 * 两条连接使用相同的属性名。修改 A 的昵称后，B 的昵称保持不变。
 *
 * <pre>{@code
 * A.name   Alice -> Alice2
 * B.name   Bob   -> Bob
 * }</pre>
 */
public class ChannelAttributeExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel a = neta.connectSync(server.getLocalSocketAddress(), pip -> {
            }, TcpProvider.newConfig());
            NetChannel b = neta.connectSync(server.getLocalSocketAddress(), pip -> {
            }, TcpProvider.newConfig());
            try (Socket peerA = server.accept(); Socket peerB = server.accept()) {
                a.setAttribute("name", "Alice");
                b.setAttribute("name", "Bob");
                show(a, "Alice");
                show(b, "Bob");

                a.setAttribute("name", "Alice2");
                show(a, "Alice2");
                show(b, "Bob");
            }
        }
    }

    private static void show(NetChannel channel, String expected) throws IOException {
        String name = (String) channel.getAttribute("name");
        System.out.println("channel " + channel.getChannelId() + " name=" + name);
        if (!StringUtils.equals(expected, name)) {
            throw new IOException("expected " + expected + ", received " + name);
        }
    }

    private static ServerSocket startServer() throws IOException {
        ServerSocket server = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(5000);
        return server;
    }
}
