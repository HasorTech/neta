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
import java.net.http.WebSocketHandshakeException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpBoot;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpStatus;

/** 两次握手都提供 echo 和 chat。服务端为 /chat 指定 chat，拒绝访问 /admin。 */
public class SubProtocolAuthorizeExample {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);

        //
        ProtoInitializer initializer = HttpBoot.server().http1()//
                .webSocket(ws -> {
                    ws.subProtocols("echo", "chat").handshakeAuthorizer((ctx, request, reply) -> {
                        if (!StringUtils.equals("/chat", request.requestPath())) {
                            reply.reject(HttpStatus.FORBIDDEN);
                            return;
                        }

                        // 覆盖默认优先级。框架仍会检查客户端是否提供了 chat。
                        var headers = new DefaultHttpHeaders();
                        try {
                            headers.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "chat");
                            reply.accept(headers);
                        } finally {
                            headers.release();
                        }
                    });
                }).onWebSocket(ctx -> {
                    // 授权在握手阶段完成，本例不发送业务消息。
                }).build();

        //
        try (NetManager neta = new NetManager()) {
            var listener = neta.bind(address, initializer, TcpProvider.newConfig());
            var client = HttpClient.newHttpClient();
            var uri = URI.create("ws://127.0.0.1:" + listener.getListenPort());
            connect(client, uri.resolve("/chat"));
            connect(client, uri.resolve("/admin"));
        }
    }

    private static void connect(HttpClient client, URI uri) throws Exception {
        try {
            var socket = client.newWebSocketBuilder().subprotocols("echo", "chat")//
                    .buildAsync(uri, new WebSocket.Listener() {
                    }).get(5, TimeUnit.SECONDS);
            System.out.println(uri.getPath() + " 协商结果 " + socket.getSubprotocol());
            socket.sendClose(WebSocket.NORMAL_CLOSURE, "").get(5, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof WebSocketHandshakeException failure && failure.getResponse().statusCode() == 403) {
                System.out.println(uri.getPath() + " 握手被拒绝，HTTP " + failure.getResponse().statusCode());
                return;
            }
            throw e;
        }
    }
}
