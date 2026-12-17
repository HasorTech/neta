/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.websocket.http3.tls;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.websocket.WebSocketMessage;
import net.hasor.neta.codec.http.websocket.WebSocketUtils;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;

/** 通过 HTTP/3 Extended CONNECT 建立一条独立的 WebSocket 流。 */
final class TlsHttp3WebSocketServer {
    static int listen(NetManager neta) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var soConfig = QuicProvider.newConfig();
        soConfig.setSslConfig(createSslConfig());
        soConfig.setTicketPolicy(QuicTicketPolicy.REJECT);

        //
        ProtoInitializer http = ctx -> {
            ctx.addLastDecoder("request", new HttpRequestAggregator(4096));
            ctx.addLastDecoder("hello", (ProtoHandler<FullHttpRequest, Object>) (context, source, target) -> {
                while (source.hasMore()) {
                    var request = source.takeMessage();
                    try {
                        var response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, ByteBuf.wrap("hello".getBytes(StandardCharsets.UTF_8)));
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
                        context.sendData(echo);
                    } finally {
                        message.release();
                    }
                }
                return ProtoStatus.Next;
            });
        };

        ProtoInitializer initializer = HttpBoot.server().http3().webSocket(ws -> ws.messageMode(true)).onHttp(http).onWebSocket(messages).build();

        //
        return neta.bind(address, initializer, soConfig).getListenPort();
    }

    private static SslConfig createSslConfig() {
        var sslConfig = new SslConfig();
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain("ssl/server.crt");
        sslConfig.setPemPrivate("ssl/server.pem");
        sslConfig.setAppProtocol(new String[] { "h3" });
        return sslConfig;
    }
}
