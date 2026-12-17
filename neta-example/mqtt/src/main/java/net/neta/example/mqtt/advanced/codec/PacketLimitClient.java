/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.advanced.codec;
import java.io.IOException;
import java.net.Socket;
import net.hasor.neta.channel.NetManager;

/** 只发送头部，观察服务端如何根据剩余长度拒绝超长报文。 */
public class PacketLimitClient {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            var server = new PacketLimitServer();
            int port = server.listen(neta);
            send(port);
            server.check();
        }
    }

    static void send(int port) throws IOException {
        try (var socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(5000);
            System.out.println("[客户端] 仅发送 30 05，声明的报文总长为 7 字节");
            socket.getOutputStream().write(new byte[] { 0x30, 0x05 });

            // 保持写端打开，确认服务端只读到报文头就会拒绝，无需等到正文或 EOF。
            if (socket.getInputStream().read() != -1) {
                throw new IOException("超长报文仍收到回复");
            }
            System.out.println("[客户端] 服务端已关闭连接");
        }
    }
}
