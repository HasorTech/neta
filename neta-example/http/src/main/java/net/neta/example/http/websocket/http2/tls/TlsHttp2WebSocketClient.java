/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.websocket.http2.tls;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslUtils;

/** WebSocket 回显示例。 */
public class TlsHttp2WebSocketClient {
    public static void main(String[] args) throws Exception {
        var replies = new ArrayBlockingQueue<String>(3);
        var soConfig = TcpProvider.newConfig();
        var sslConfig = createSslConfig();
        String scheme = "https";

        //
        ProtoInitializer initializer = ctx -> {
            ctx.addLast("tls", new SslDuplex(sslConfig));
            ProtoHelper.standard().nextDuplex("h2-frame", new Http2FrameDuplex(false)).nextDuplex("h2-object", new Http2ObjectDuplex(false)).nextPartition("streams", new Http2ObjectPartitionSelector(), partition -> {
                var policy = new Http2ObjectPartitionPolicy();
                partition.policy(policy).byDefault(controlStream -> {
                    controlStream.addLast("control", new Http2ObjectStreamManager(partition.control(), policy));
                }).byInitializer(application -> {
                    var control = new ProtoRoutingControl[1];
                    var routing = ProtoHelper.<HttpObject, HttpObject>typedRoutingAsDefault("http", branch -> {
                        branch.addLast("handshake", new WebSocketClientUpgradeRouteDuplex(control[0], WebSocketVersion.V13, "socket"));
                        branch.addLastDecoder("response", new HttpResponseAggregator(4096));
                        branch.addLastDecoder("http", (ProtoHandler<FullHttpResponse, Object>) (context, source, target) -> {
                            while (source.hasMore()) {
                                var response = source.takeMessage();
                                try {
                                    if (response.streamId() == 1) {
                                        var request = WebSocketUtils.createHttp2Handshake(WebSocketVersion.V13, "wss://localhost/echo");
                                        request.streamId(3);
                                        sendFromConnection(context, request);
                                    } else {
                                        replies.add("parallel " + response.protocolVersion() + " " + response.status().code() + " " + new String(response.content().asByteArray(), StandardCharsets.UTF_8));
                                        sendFromConnection(context, new CloseMessage(3));
                                    }
                                } finally {
                                    response.release();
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
                                    replies.add(new String(message.content().asByteArray(), StandardCharsets.UTF_8));
                                    var check = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/hello");
                                    check.scheme(scheme).streamId(5);
                                    check.setHeader(HttpHeaderNames.HOST, "localhost");
                                    sendFromConnection(context, check);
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
        try (NetManager server = new NetManager(); NetManager neta = new NetManager()) {
            var address = new InetSocketAddress("127.0.0.1", TlsHttp2WebSocketServer.listen(server));
            var channel = neta.connectSync(address, initializer, soConfig);
            var firstHandshake = new AtomicBoolean(true);
            channel.subscribeEvent(payload -> {
                if (payload.getEvent().getData() instanceof WebSocketHandshakeEvent event && firstHandshake.getAndSet(false)) {
                    System.out.println("WebSocket ready on " + event.requestProtocolVersion());
                    channel.sendData(WebSocketUtils.textMessage(ByteBuf.wrap("ping".getBytes(StandardCharsets.UTF_8))).streamId(event.streamId()));
                } else if (payload.getEvent().getData() instanceof WebSocketCloseEvent event) {
                    replies.add("WebSocket closed: " + event.statusCode());
                }
            });

            // The response to this first request arrives after the peer's SETTINGS.
            var request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/hello");
            request.scheme(scheme).streamId(1);
            request.setHeader(HttpHeaderNames.HOST, "localhost");
            channel.sendData(request);
            for (String expected : List.of("echo:ping", "parallel HTTP/2.0 200 hello", "WebSocket closed: 1000")) {
                String reply = replies.poll(10, TimeUnit.SECONDS);
                if (!StringUtils.equals(expected, reply)) {
                    throw new IOException("expected " + expected + ", received " + reply);
                }
                System.out.println(reply);
            }
            channel.close().get(5, TimeUnit.SECONDS);
        }
    }

    // Schedule connection writes after the current stream callback returns.
    private static void sendFromConnection(ProtoContext context, Object message) {
        var service = (SoContextService) context.getSoContext();
        var channel = (NetChannel) context.getChannel();
        service.submitSoTask(new SimpleTask(() -> {
            channel.sendData(message).onFailed(failure -> System.err.println(failure.getCause()));
        }), null);
    }

    private static final class CloseMessage extends AbstractWebSocketMessage {
        private CloseMessage(long streamId) {
            initMessage(FINAL_SEQUENCE, ByteBuf.wrap(new byte[] { 3, (byte) 232 }));
            streamId(streamId);
        }

        @Override
        public WebSocketOpcode type() {
            return WebSocketOpcode.CLOSE;
        }

        @Override
        protected void recycle() {
        }
    }

    private static SslConfig createSslConfig() throws GeneralSecurityException, IOException {
        var sslConfig = new SslConfig();
        var trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        try (var certificate = TlsHttp2WebSocketClient.class.getResourceAsStream("/ssl/ca.crt")) {
            trustStore.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(certificate)[0]);
        }
        sslConfig.setKeyStore(trustStore);
        sslConfig.setEndpointAlgorithm("HTTPS");
        sslConfig.setPeerHost("localhost");
        sslConfig.setAppProtocol(new String[] { "h2" });
        return sslConfig;
    }
}
