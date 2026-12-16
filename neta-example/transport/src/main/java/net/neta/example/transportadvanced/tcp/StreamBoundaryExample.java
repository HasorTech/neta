/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.tcp;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;

/**
 * 写入 AB 和 CD。对端先取一个字节，再取三个字节，读出的内容可以跨越两次写入。
 *
 * <pre>{@code
 * write   [A B] [C D]
 * read    [A] [B C D]
 * }</pre>
 */
public class StreamBoundaryExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = startServer()) {
            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), pip -> {
            }, TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                channel.sendData(ByteBuf.wrap("AB".getBytes(StandardCharsets.US_ASCII))).get(5, TimeUnit.SECONDS);
                channel.sendData(ByteBuf.wrap("CD".getBytes(StandardCharsets.US_ASCII))).get(5, TimeUnit.SECONDS);

                // readNBytes 按应用指定的长度读取，底层可能经过多次 read。
                InputStream input = peer.getInputStream();
                String first = new String(input.readNBytes(1), StandardCharsets.US_ASCII);
                String next = new String(input.readNBytes(3), StandardCharsets.US_ASCII);
                System.out.printf("写入 [AB] [CD]，读出 [%s] [%s]%n", first, next);
                if (!StringUtils.equals("A", first) || !StringUtils.equals("BCD", next)) {
                    throw new IOException("字节序列不完整");
                }
            }
        }
    }

    private static ServerSocket startServer() throws IOException {
        ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
        server.setSoTimeout(5000);
        return server;
    }
}
