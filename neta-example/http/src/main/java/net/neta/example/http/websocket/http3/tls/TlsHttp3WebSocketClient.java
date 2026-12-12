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
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.Http3ConnectionHandler;
import net.hasor.neta.codec.http.h3.Http3Context;
import net.hasor.neta.codec.http.h3.Http3Settings;
import net.hasor.neta.codec.http.websocket.WebSocketFrame;
import net.hasor.neta.codec.http.websocket.WebSocketFrameDuplex;
import net.hasor.neta.codec.http.websocket.WebSocketOpcode;
import net.hasor.neta.codec.http.websocket.WebSocketVersion;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/** 通过 HTTP/3 Extended CONNECT 建立一条独立的 WebSocket 流。 */
public class TlsHttp3WebSocketClient {
    public static void main(String[] args) throws Exception {
        var replies = new ArrayBlockingQueue<String>(3);
        var settings = Http3Settings.defaultLocalSettings(false);
        var soConfig = QuicProvider.newConfig();
        soConfig.setSslConfig(createSslConfig());

        //
        var websocketStream = new AtomicReference<QuicStreamChannel>();
        ProtoInitializer initializer = Http3ConnectionHandler.withDefaults(settings, ctx -> {
            if (!(ctx.getChannel() instanceof QuicStreamChannel stream) || !stream.isBidi()) {
                return;
            }

            var routeControl = new ProtoRoutingControl[1];
            var route = ProtoHelper.<HttpObject, HttpObject>typedRoutingAsDefault("http", http -> {
                http.addLast("extended-connect", new Handshake(routeControl[0], websocketStream, replies));
            }).branchByInitializer("socket", socket -> {
                socket.addLast("ws-frame", new WebSocketFrameDuplex(WebSocketVersion.V13));
                socket.addLastDecoder("frames", (ProtoHandler<WebSocketFrame, Object>) (context, source, target) -> {
                    while (source.hasMore()) {
                        var frame = source.takeMessage();
                        try {
                            if (frame.isMasked()) {
                                throw new IOException("unexpected WebSocket mask bit");
                            }
                            if (frame.opcode() == WebSocketOpcode.TEXT && frame.isFinalFragment()) {
                                replies.add(new String(frame.content().asByteArray(), StandardCharsets.UTF_8));
                                websocketStream.set(stream);
                                get(stream.getParent(), "/parallel");
                            } else if (frame.opcode() == WebSocketOpcode.CLOSE) {
                                stream.shutdownOutput().onCompleted(closed -> replies.add("WebSocket closed")).onFailed(failure -> System.err.println(failure.getCause()));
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
        try (NetManager server = new NetManager(); NetManager neta = new NetManager()) {
            var address = new InetSocketAddress("127.0.0.1", TlsHttp3WebSocketServer.listen(server));
            var connection = (QuicChannel) neta.connectSync(address, initializer, soConfig);
            get(connection, "/before");
            for (String expected : List.of("echo:ping", "parallel HTTP/3 200 hello", "WebSocket closed")) {
                String reply = replies.poll(10, TimeUnit.SECONDS);
                if (!StringUtils.equals(expected, reply)) {
                    throw new IOException("expected " + expected + ", received " + reply);
                }
                System.out.println(reply);
            }
        }
    }

    private static final SecureRandom MASK_RANDOM = new SecureRandom();

    private static WebSocketFrame masked(WebSocketOpcode opcode, byte[] body) {
        byte[] mask = new byte[4];
        MASK_RANDOM.nextBytes(mask);
        return WebSocketFrame.create(opcode, true, true, mask, ByteBuf.wrap(body));
    }

    private static void get(QuicChannel connection, String path) throws IOException {
        var request = new DefaultFullHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.GET, path);
        request.scheme("https").setHeader(HttpHeaderNames.HOST, "localhost");
        connection.newBidiStreamSync().sendData(request);
    }

    /** The HTTP branch handles the extended CONNECT headers before switching to the frame branch. */
    private static final class Handshake implements ProtoDuplex<HttpObject, HttpObject, HttpObject, HttpObject> {
        private final ProtoRoutingControl                routing;
        private final AtomicReference<QuicStreamChannel> websocketStream;
        private final BlockingQueue<String>              replies;
        private       boolean                            websocket;
        private       int                                status;
        private final StringBuilder                      body = new StringBuilder();

        private Handshake(ProtoRoutingControl routing, AtomicReference<QuicStreamChannel> websocketStream, BlockingQueue<String> replies) {
            this.routing = routing;
            this.websocketStream = websocketStream;
            this.replies = replies;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, boolean receive, ProtoRcvQueue<HttpObject> reads, ProtoSndQueue<HttpObject> inbound, ProtoRcvQueue<HttpObject> writes, ProtoSndQueue<HttpObject> outbound) throws IOException {
            if (!receive) {
                HttpObject next = writes.peekMessage();
                if (next instanceof HttpRequest request) {
                    this.websocket = HttpMethod.CONNECT.equals(request.method());
                }
                return outbound.offerMessage(writes) ? ProtoStatus.Next : ProtoStatus.Stop;
            }

            while (reads.hasMore()) {
                var message = reads.takeMessage();
                try {
                    if (message instanceof HttpResponse response) {
                        this.status = response.status().code();
                    } else if (message instanceof LastHttpHeaders && this.websocket) {
                        if (this.status != 200) {
                            throw new IOException("extended CONNECT returned " + this.status);
                        }
                        this.routing.switchRoute("socket");
                        System.out.println("HTTP/3 WebSocket ready");
                        ((SoContextService) context.getSoContext()).submitSoTask(new SimpleTask(() -> {
                            ((NetChannel) context.getChannel()).sendData(masked(WebSocketOpcode.TEXT, "ping".getBytes(StandardCharsets.UTF_8)));
                        }), null);
                    } else if (message instanceof HttpContent content) {
                        this.body.append(new String(content.content().asByteArray(), StandardCharsets.UTF_8));
                        if (content instanceof LastHttpContent) {
                            var stream = (QuicStreamChannel) context.getChannel();
                            if (stream.getStreamId() == 0) {
                                Http3Context h3 = context.context(Http3Context.class);
                                if (!h3.enableConnectProtocol()) {
                                    throw new IOException("peer disabled extended CONNECT");
                                }
                                var request = new DefaultFullHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.CONNECT, "/echo");
                                request.scheme("https").setHeader(HttpHeaderNames.HOST, "localhost");
                                request.setHeader(HttpHeaderNames.PSEUDO_PROTOCOL, HttpHeaderValues.WEBSOCKET);
                                request.setHeader(HttpHeaderNames.SEC_WEBSOCKET_VERSION, "13");
                                stream.getParent().newBidiStreamSync().sendData(request);
                            } else {
                                this.replies.add("parallel HTTP/3 " + this.status + " " + this.body);
                                QuicStreamChannel socket = this.websocketStream.getAndSet(null);
                                socket.sendData(masked(WebSocketOpcode.CLOSE, new byte[] { 3, (byte) 232 }));
                            }
                        }
                    }
                } finally {
                    message.release();
                }
            }
            return ProtoStatus.Next;
        }
    }

    private static SslConfig createSslConfig() throws GeneralSecurityException, IOException {
        var sslConfig = new SslConfig();
        var trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (var certificate = TlsHttp3WebSocketClient.class.getResourceAsStream("/ssl/ca.crt")) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setKeyStore(trustStore);
        sslConfig.setEndpointAlgorithm("HTTPS");
        sslConfig.setPeerHost("localhost");
        sslConfig.setAppProtocol(new String[] { "h3" });
        return sslConfig;
    }
}
