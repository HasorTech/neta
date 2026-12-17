/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.websocket.h2c;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.websocket.WebSocketMessage;
import net.hasor.neta.codec.http.websocket.WebSocketUtils;

/** HTTP/1.1 Upgrade 到 HTTP/2。 */
final class H2cWebSocketServer {
    static int listen(NetManager neta) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = TcpProvider.newConfig();

        //
        ProtoInitializer http = ctx -> {
            ctx.addLastDecoder("request", new HttpRequestAggregator(4096));
            ctx.addLastDecoder("hello", (ProtoHandler<FullHttpRequest, Object>) (context, source, target) -> {
                while (source.hasMore()) {
                    var request = source.takeMessage();
                    try {
                        var response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, ByteBuf.wrap("hello".getBytes(StandardCharsets.UTF_8)));
                        response.streamId(request.streamId());
                        context.sendData(response);
                    } finally {
                        request.release();
                    }
                }
                return ProtoStatus.Next;
            });
        };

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

        ProtoInitializer initializer = HttpBoot.server().http1(h1 -> h1.h2c(true)).webSocket(ws -> ws.messageMode(true)).onHttp(http).onWebSocket(messages).build();

        //
        return neta.bind(address, initializer, soConfig).getListenPort();
    }
}
