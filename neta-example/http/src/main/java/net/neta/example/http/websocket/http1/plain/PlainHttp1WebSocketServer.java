/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.websocket.http1.plain;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.HttpBoot;
import net.hasor.neta.codec.http.websocket.WebSocketMessage;
import net.hasor.neta.codec.http.websocket.WebSocketUtils;
import okhttp3.*;

/** WebSocket 回显示例。 */
public class PlainHttp1WebSocketServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = TcpProvider.newConfig();

        //
        ProtoInitializer messages = ctx -> {
            ctx.addLastDecoder("messages", (ProtoHandler<WebSocketMessage, Object>) (context, source, target) -> {
                while (source.hasMore()) {
                    var message = source.takeMessage();
                    try {
                        String text = new String(message.content().asByteArray(), StandardCharsets.UTF_8);
                        var echo = WebSocketUtils.textMessage(ByteBuf.wrap(("echo:" + text).getBytes(StandardCharsets.UTF_8)));
                        echo.streamId(message.streamId());
                        context.sendData(echo);
                    } finally {
                        message.release();
                    }
                }
                return ProtoStatus.Next;
            });
        };

        ProtoInitializer initializer = HttpBoot.server().http1().webSocket(ws -> ws.messageMode(true)).onWebSocket(messages).build();

        //
        try (NetManager neta = new NetManager()) {
            var listener = neta.bind(address, initializer, soConfig);
            int port = listener.getListenPort();
            var replies = new ArrayBlockingQueue<Object>(2);
            var builder = new OkHttpClient.Builder().callTimeout(10, TimeUnit.SECONDS);
            var client = builder.build();
            var request = new Request.Builder().url("ws://localhost:" + port + "/echo").build();
            var socket = client.newWebSocket(request, new WebSocketListener() {
                @Override
                public void onOpen(WebSocket socket, Response response) {
                    socket.send("ping");
                }

                @Override
                public void onMessage(WebSocket socket, String text) {
                    replies.add(text);
                    socket.close(1000, "");
                }

                @Override
                public void onClosed(WebSocket socket, int code, String reason) {
                    replies.add(code);
                }

                @Override
                public void onFailure(WebSocket socket, Throwable error, Response response) {
                    replies.offer(error);
                }
            });

            try {
                Object reply = replies.poll(10, TimeUnit.SECONDS);
                Object closed = replies.poll(10, TimeUnit.SECONDS);
                if (!(reply instanceof String text && StringUtils.equals("echo:ping", text)) || !Integer.valueOf(1000).equals(closed)) {
                    throw new IOException("WebSocket reply=" + reply + ", close=" + closed);
                }
                System.out.println(reply);
                System.out.println("WebSocket closed " + closed);
            } finally {
                socket.cancel();
                client.dispatcher().executorService().shutdown();
                client.connectionPool().evictAll();
            }
        }
    }
}
