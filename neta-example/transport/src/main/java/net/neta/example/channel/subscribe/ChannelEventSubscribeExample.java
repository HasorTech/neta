/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.channel.subscribe;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoInputCloseEvent;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringEncoder;

/**
 * 只订阅当前通道的输入关闭事件。对端停止发送后，本地仍可以回复。
 *
 * <pre>{@code
 * peer.shutdownOutput() -> EOF -> SoInputCloseEvent
 * peer.readLine()       <- bye <- channel.sendData()
 * }</pre>
 */
public class ChannelEventSubscribeExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), textEncoder(), TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                channel.subscribeEvent(payload -> payload.getEvent().getEventType() == SoInputCloseEvent.class, payload -> {
                    System.out.println("[通道] 收到 " + payload.getEvent().getEventType().getSimpleName());
                    channel.sendData("bye\n");
                });

                peer.shutdownOutput();
                var reader = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
                String line = reader.readLine();
                System.out.println("[对端] 读到 " + line);
                if (!StringUtils.equals("bye", line)) {
                    throw new IOException("未收到事件回调中的答复");
                }
            }
        }
    }

    private static ProtoInitializer textEncoder() {
        return pip -> pip.nextEncoder("text", new StringEncoder(StandardCharsets.UTF_8));
    }

    private static ServerSocket startServer() throws IOException {
        ServerSocket server = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(5000);
        return server;
    }
}
