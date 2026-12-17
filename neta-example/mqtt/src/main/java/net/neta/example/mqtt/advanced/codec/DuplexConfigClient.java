/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.advanced.codec;
import java.io.IOException;
import java.net.Socket;
import java.util.Arrays;
import java.util.HexFormat;
import net.hasor.neta.channel.NetManager;

/** 用原始字节核对双工器的入站和出站报文长度。 */
public class DuplexConfigClient {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            int port = DuplexConfigServer.listen(neta);
            exchange(port);
        }
    }

    static void exchange(int port) throws IOException {
        var hex = HexFormat.ofDelimiter(" ");
        // 主题 t 后的 00 是 MQTT 5 的属性长度。载荷从 23 变为 23°C。
        byte[] request = hex.parseHex("30 06 00 01 74 00 32 33");
        byte[] expected = hex.parseHex("30 09 00 01 74 00 32 33 c2 b0 43");

        try (var socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(5000);
            System.out.println("[客户端] 发送 " + request.length + " 字节 " + hex.formatHex(request));
            socket.getOutputStream().write(request);

            byte[] reply = socket.getInputStream().readNBytes(expected.length);
            System.out.println("[客户端] 收到 " + reply.length + " 字节 " + hex.formatHex(reply));
            if (!Arrays.equals(expected, reply)) {
                throw new IOException("回复的 MQTT 5 报文与预期不符");
            }
        }
    }
}
