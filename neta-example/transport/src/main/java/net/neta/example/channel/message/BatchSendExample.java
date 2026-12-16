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
 * 一次提交三条消息。对端按换行符读取，消息边界与 TCP 分包无关。
 *
 * <pre>{@code
 * sendData([A, B, C]) -> peer -> A -> B -> C
 * }</pre>
 */
public class BatchSendExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), textEncoder(), TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                String[] messages = { "A\n", "B\n", "C\n" };
                channel.sendData(messages).get(5, TimeUnit.SECONDS);
                System.out.println("[本地] 一次提交 " + messages.length + " 条消息");

                var reader = new BufferedReader(new InputStreamReader(peer.getInputStream(), StandardCharsets.UTF_8));
                for (String message : messages) {
                    String line = reader.readLine();
                    System.out.println("[对端] 读到 " + line);
                    if (!StringUtils.equals(message, line + "\n")) {
                        throw new IOException("消息顺序或内容不符");
                    }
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
