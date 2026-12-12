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
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.websocket.*;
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
        ProtoInitializer initializer = ctx -> {
            ctx.addLast("tls", new SslDuplex(sslConfig));
            ProtoHelper.standard().nextDuplex("h2-frame", new Http2FrameDuplex(true)).nextDuplex("h2-object", new Http2ObjectDuplex(true)).nextPartition("streams", new Http2ObjectPartitionSelector(), partition -> {
                var policy = new Http2ObjectPartitionPolicy();
                partition.policy(policy).byDefault(controlStream -> {
                    controlStream.addLast("control", new Http2ObjectStreamManager(partition.control(), policy));
                }).byInitializer(application -> {
                    var control = new ProtoRoutingControl[1];
                    var routing = ProtoHelper.<HttpObject, HttpObject>typedRoutingAsDefault("http", branch -> {
                        branch.addLast("handshake", new WebSocketServerUpgradeRouteDuplex(control[0], WebSocketVersion.V13, "socket", (request, response) -> response.accept()));
                        branch.addLastDecoder("request", new HttpRequestAggregator(4096));
                        branch.addLastDecoder("hello", (ProtoHandler<FullHttpRequest, Object>) (context, source, target) -> {
                            while (source.hasMore()) {
                                var request = source.takeMessage();
                                try {
                                    var response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ByteBuf.wrap("hello".getBytes(StandardCharsets.UTF_8)));
                                    response.streamId(request.streamId());
                                    context.sendData(response);
                                } finally {
                                    request.release();
                                }
                            }
                            return ProtoStatus.Next;
                        });
                    }).branchByInitializer("socket", stream -> {
                        stream.addLast("ws-frame", new WebSocketFrameDuplex(WebSocketVersion.V13));
                        stream.addLast("ws-message", new WebSocketMessageDuplex());
                        stream.addLastDecoder("messages", (ProtoHandler<WebSocketMessage, Object>) (context, source, target) -> {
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
                    });
                    control[0] = routing.control();
                    application.addLast("websocket-route", routing.build());
                });
            }).build().config(ctx);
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
