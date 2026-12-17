/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.advanced.codec;
import java.io.IOException;
import java.net.Socket;
import java.util.HexFormat;
import net.hasor.neta.channel.NetManager;

/** 通过 TCP 发送一条 MQTT 3.1.1 的 QoS 0 PUBLISH，主题 t，内容 23。 */
public class PublishDecoderClient {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            var server = new PublishDecoderServer();
            int port = server.listen(neta);
            send(port);
            server.check();
        }
    }

    static void send(int port) throws IOException {
        try (var socket = new Socket("127.0.0.1", port)) {
            var bytes = HexFormat.ofDelimiter(" ").parseHex("30 05 00 01 74 32 33");
            socket.getOutputStream().write(bytes);
        }
    }
}
