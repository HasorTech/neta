/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.codec.base64;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.base64.Base64Encoder;
import static java.nio.charset.StandardCharsets.US_ASCII;

/**
 * 每次写入后读取已编码的四个字符。余下的字节留给下一次写入，发送 {@link ByteBuf#LAST} 才补齐等号。
 *
 * <pre>{@code
 * ABCD   EFGH   IJ     LAST
 *   |      |     |      |
 * QUJD   REVG   R0hJ   Sg==
 * }</pre>
 */
public class Base64StreamExample {
    public static void main(String[] args) throws Exception {
        ProtoInitializer initializer = ctx -> ctx.nextEncoder("base64", new Base64Encoder());
        try (NetManager neta = new NetManager(); ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(5000);

            var channel = neta.connectSync(server.getLocalSocketAddress(), initializer, TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                channel.sendData(ByteBuf.wrap("ABCD".getBytes(US_ASCII)));
                expect(peer, "QUJD");
                channel.sendData(ByteBuf.wrap("EFGH".getBytes(US_ASCII)));
                expect(peer, "REVG");
                channel.sendData(ByteBuf.wrap("IJ".getBytes(US_ASCII)));
                expect(peer, "R0hJ");

                channel.sendData(ByteBuf.LAST).get(5, TimeUnit.SECONDS);
                expect(peer, "Sg==");
            }
        }
    }

    private static void expect(Socket peer, String expected) throws IOException {
        String chunk = new String(peer.getInputStream().readNBytes(4), US_ASCII);
        if (!StringUtils.equals(expected, chunk)) {
            throw new IOException("expected " + expected + ", received " + chunk);
        }
        System.out.println(chunk);
    }
}
