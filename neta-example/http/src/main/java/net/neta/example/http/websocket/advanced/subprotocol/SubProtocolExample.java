/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.websocket.advanced.subprotocol;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.HttpBoot;

/** 客户端先列 chat.v1，服务端优先选择双方都支持的 chat.v2。 */
public class SubProtocolExample {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);

        //
        ProtoInitializer initializer = HttpBoot.server().http1()//
                .webSocket(ws -> {
                    ws.subProtocols("chat.v2", "chat.v1");
                    System.out.println("[服务端] 优先顺序 " + ws.subProtocols());
                })//
                .onWebSocket(ctx -> {
                    // 只观察握手结果，两个版本共用这条管线。
                }).build();

        //
        try (NetManager neta = new NetManager()) {
            var listener = neta.bind(address, initializer, TcpProvider.newConfig());
            var uri = URI.create("ws://127.0.0.1:" + listener.getListenPort() + "/chat");
            var client = HttpClient.newHttpClient();
            connect(client, uri, "chat.v1", "chat.v2");
            connect(client, uri, "chat.v1");
        }
    }

    private static void connect(HttpClient client, URI uri, String first, String... others) throws Exception {
        var socket = client.newWebSocketBuilder().subprotocols(first, others)//
                .buildAsync(uri, new WebSocket.Listener() {
                }).get(5, TimeUnit.SECONDS);
        System.out.println("[客户端] 协商结果 " + socket.getSubprotocol());
        socket.sendClose(WebSocket.NORMAL_CLOSURE, "").get(5, TimeUnit.SECONDS);
    }
}
