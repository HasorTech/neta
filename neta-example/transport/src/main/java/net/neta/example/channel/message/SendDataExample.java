/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.channel.message;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.string.StringEncoder;

/**
 * 观察发送任务的完成状态，再由对端独立读取并核对消息。
 *
 * <pre>{@code
 * sendData -> send completed
 * peer     -> readLine -> hello
 * }</pre>
 */
public class SendDataExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), textEncoder(), TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                var sent = channel.sendData("hello\n");
                sent.get(5, TimeUnit.SECONDS);
                System.out.println("[本地] 发送任务已完成 = " + sent.isDone());

                // 发送完成不代表对端应用已读取消息。
                var reader = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
                String line = reader.readLine();
                System.out.println("[对端] 读到 " + line);
                if (!StringUtils.equals("hello", line)) {
                    throw new IOException("未收到 hello");
                }
            }
        }
    }

    private static ProtoInitializer textEncoder() {
        return ProtoHelper.standard().nextEncoder("text", new StringEncoder(StandardCharsets.UTF_8)).build();
    }

    private static ServerSocket startServer() throws IOException {
        ServerSocket server = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(5000);
        return server;
    }
}
