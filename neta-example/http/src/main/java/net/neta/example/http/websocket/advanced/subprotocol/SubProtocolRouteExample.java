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
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.HttpBoot;
import net.hasor.neta.codec.http.websocket.WebSocketMessage;
import net.hasor.neta.codec.http.websocket.WebSocketUtils;

/** 两条连接访问同一路径，发送相同的 ping。chat 添加昵称，echo 原样返回。 */
public class SubProtocolRouteExample {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);

        // 分支名就是支持的子协议。每条连接只在握手成功后选路一次。
        ProtoInitializer initializer = HttpBoot.server().http1()//
                .webSocket(ws -> ws.messageMode(true).aggregateFragments(true))//
                .onWebSocket("chat", ctx -> ctx.nextDecoder("chat", reply(text -> "Alice: " + text)))//
                .onWebSocket("echo", ctx -> ctx.nextDecoder("echo", reply(text -> text)))//
                .build();

        //
        try (NetManager neta = new NetManager()) {
            var listener = neta.bind(address, initializer, TcpProvider.newConfig());
            var uri = URI.create("ws://127.0.0.1:" + listener.getListenPort() + "/messages");
            var client = HttpClient.newHttpClient();
            var replies = new ArrayBlockingQueue<String>(2);
            var chat = connect(client, uri, "chat", replies);
            var echo = connect(client, uri, "echo", replies);

            // 两次握手都已完成，后建立的 echo 连接不会改变 chat 的处理方式。
            for (var socket : List.of(chat, echo)) {
                socket.sendText("ping", true).get(5, TimeUnit.SECONDS);
                var response = replies.poll(5, TimeUnit.SECONDS);
                if (response == null) {
                    throw new IllegalStateException("未收到 " + socket.getSubprotocol() + " 回复");
                }
                System.out.println(socket.getSubprotocol() + " 发送 ping，收到 " + response);
                socket.sendClose(WebSocket.NORMAL_CLOSURE, "").get(5, TimeUnit.SECONDS);
            }
        }
    }

    private static ProtoHandler<WebSocketMessage, Object> reply(UnaryOperator<String> handler) {
        return (context, source, target) -> {
            while (source.hasMore()) {
                var message = source.takeMessage();
                try {
                    var text = new String(message.content().asByteArray(), StandardCharsets.UTF_8);
                    var response = handler.apply(text).getBytes(StandardCharsets.UTF_8);
                    context.sendData(WebSocketUtils.textMessage(ByteBuf.wrap(response)));
                } finally {
                    message.release();
                }
            }
            return ProtoStatus.Next;
        };
    }

    private static WebSocket connect(HttpClient client, URI uri, String protocol, ArrayBlockingQueue<String> replies) throws Exception {
        return client.newWebSocketBuilder().subprotocols(protocol).buildAsync(uri, new WebSocket.Listener() {
            private final StringBuilder text = new StringBuilder();

            @Override
            public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last) {
                text.append(data);
                if (last) {
                    replies.add(text.toString());
                }
                return WebSocket.Listener.super.onText(socket, data, last);
            }
        }).get(5, TimeUnit.SECONDS);
    }
}
