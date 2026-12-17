/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.advanced.codec;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.HexFormat;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;

/** 从 TCP 连接读取原始字节，检查 PUBLISH 的编码结果。 */
public class PublishEncoderServer {
    public static void main(String[] args) throws Exception {
        try (var server = listen(); NetManager neta = new NetManager()) {
            PublishEncoderClient.send(neta, server.getLocalSocketAddress());
            check(server);
        }
    }

    static ServerSocket listen() throws IOException {
        return new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
    }

    static void check(ServerSocket peer) throws IOException {
        peer.setSoTimeout(5000);
        try (var socket = peer.accept()) {
            socket.setSoTimeout(5000);
            byte[] bytes = socket.getInputStream().readAllBytes();
            String result = HexFormat.ofDelimiter(" ").formatHex(bytes);
            if (!StringUtils.equals("30 05 00 01 74 32 33", result)) {
                throw new IOException("收到意外结果 " + result);
            }
            System.out.println(result);
        }
    }
}
