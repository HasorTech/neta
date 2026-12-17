/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.websocket.http2.tls;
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
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;

/** WebSocket 回显示例。 */
final class TlsHttp2WebSocketServer {
    static int listen(NetManager neta) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = TcpProvider.newConfig();
        var sslConfig = createSslConfig();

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

        ProtoInitializer pipeline = HttpBoot.server()//
                .http2()//
                .webSocket(ws -> ws.messageMode(true))//
                .onHttp(http)//
                .onWebSocket(messages).build();
        ProtoInitializer initializer = ctx -> {
            ctx.nextDuplex("ssl", new SslDuplex(sslConfig))//
                    .nextInitializer(pipeline);
        };

        //
        return neta.bind(address, initializer, soConfig).getListenPort();
    }

    private static SslConfig createSslConfig() {
        var sslConfig = new SslConfig();
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain("ssl/server.crt");
        sslConfig.setPemPrivate("ssl/server.pem");
        sslConfig.setAppProtocol(new String[] { "h2" });
        return sslConfig;
    }
}
