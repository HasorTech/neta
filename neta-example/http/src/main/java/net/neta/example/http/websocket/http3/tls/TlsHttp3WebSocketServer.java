/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.websocket.http3.tls;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.Http3ConnectionHandler;
import net.hasor.neta.codec.http.h3.Http3Settings;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;

/** 通过 HTTP/3 Extended CONNECT 建立一条独立的 WebSocket 流。 */
final class TlsHttp3WebSocketServer {
    static int listen(NetManager neta) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 0);
        var settings = Http3Settings.defaultLocalSettings(true);
        var soConfig = QuicProvider.newConfig();
        soConfig.setSslConfig(createSslConfig());
        soConfig.setTicketPolicy(QuicTicketPolicy.REJECT);

        //
        ProtoInitializer initializer = Http3ConnectionHandler.withDefaults(settings, ctx -> {
            if (!(ctx.getChannel() instanceof QuicStreamChannel stream) || !stream.isBidi()) {
                return;
            }

            var routeControl = new ProtoRoutingControl[1];
            var route = ProtoHelper.<HttpObject, HttpObject>typedRoutingAsDefault("http", http -> {
                http.addLast("extended-connect", new Handshake(routeControl[0]));
            }).branchByInitializer("socket", socket -> {
                socket.addLast("ws-frame", new WebSocketFrameDuplex(WebSocketVersion.V13));
                socket.addLastDecoder("frames", (ProtoHandler<WebSocketFrame, Object>) (context, source, target) -> {
                    while (source.hasMore()) {
                        var frame = source.takeMessage();
                        try {
                            if (!frame.isMasked()) {
                                throw new IOException("unexpected WebSocket mask bit");
                            }
                            if (frame.opcode() == WebSocketOpcode.TEXT && frame.isFinalFragment()) {
                                String text = new String(frame.content().asByteArray(), StandardCharsets.UTF_8);
                                context.sendData(WebSocketUtils.textFrame("echo:" + text));
                            } else if (frame.opcode() == WebSocketOpcode.CLOSE) {
                                var close = WebSocketUtils.closeFrame(false, null, frame.content().retain());
                                context.sendData(close).onCompleted(sent -> stream.shutdownOutput());
                            } else {
                                throw new IOException("expected one complete text frame or CLOSE");
                            }
                        } finally {
                            frame.release();
                        }
                    }
                    return ProtoStatus.Next;
                });
            });
            routeControl[0] = route.control();
            ctx.addLast("websocket-route", route.build());
        });

        //
        return neta.bind(address, initializer, soConfig).getListenPort();
    }

    /** The HTTP branch handles the extended CONNECT headers before switching to the frame branch. */
    private static final class Handshake implements ProtoDuplex<HttpObject, HttpObject, HttpObject, HttpObject> {
        private final ProtoRoutingControl routing;
        private       HttpMethod          method;
        private       String              path;

        private Handshake(ProtoRoutingControl routing) {
            this.routing = routing;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, boolean receive, ProtoRcvQueue<HttpObject> reads, ProtoSndQueue<HttpObject> inbound, ProtoRcvQueue<HttpObject> writes, ProtoSndQueue<HttpObject> outbound) throws IOException {
            if (!receive) {
                return outbound.offerMessage(writes) ? ProtoStatus.Next : ProtoStatus.Stop;
            }

            while (reads.hasMore()) {
                var message = reads.takeMessage();
                try {
                    if (message instanceof HttpRequest request) {
                        this.method = request.method();
                        this.path = request.uri();
                    } else if (message instanceof LastHttpHeaders headers) {
                        if (HttpMethod.CONNECT.equals(this.method) && StringUtils.equals("/echo", this.path) && StringUtils.equalsIgnoreCase(HttpHeaderValues.WEBSOCKET, headers.getString(HttpHeaderNames.PSEUDO_PROTOCOL)) && StringUtils.equals("13", headers.getString(HttpHeaderNames.SEC_WEBSOCKET_VERSION))) {
                            // Successful extended CONNECT keeps the QUIC request stream open for WebSocket frames.
                            context.sendData(new DefaultFullHttpResponse(HttpVersion.HTTP_3_0, HttpStatus.OK, ByteBuf.EMPTY));
                            this.routing.switchRoute("socket");
                        } else if (HttpMethod.GET.equals(this.method)) {
                            byte[] body = "hello".getBytes(StandardCharsets.UTF_8);
                            var response = new DefaultFullHttpResponse(HttpVersion.HTTP_3_0, HttpStatus.OK, ByteBuf.wrap(body));
                            context.sendData(response);
                        } else {
                            context.sendData(new DefaultFullHttpResponse(HttpVersion.HTTP_3_0, HttpStatus.BAD_REQUEST, ByteBuf.EMPTY));
                        }
                    }
                } finally {
                    message.release();
                }
            }
            return ProtoStatus.Next;
        }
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
