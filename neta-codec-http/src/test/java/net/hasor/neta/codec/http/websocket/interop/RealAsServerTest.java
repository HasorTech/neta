/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket.interop;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.routing.ProtoRoutingBuilder;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.websocket.NetaWebSocketClientHarness;
import net.hasor.neta.codec.http.real.websocket.NetaWebSocketClientHarness.HttpResponseView;
import net.hasor.neta.codec.http.routing.HttpRouteKey;
import net.hasor.neta.codec.http.websocket.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

public class RealAsServerTest extends AbstractWebSocketTest {
    private static final String BRANCH_HTTP = "http";
    private static final String WS_PATH     = "/chat";
    private              long   activeAllocations;

    @BeforeEach
    public void captureAllocations() {
        this.activeAllocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
    }

    @AfterEach
    public void verifyReleasedAllocations() {
        assertEquals(this.activeAllocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "test peers must release received buffers");
    }

    private <T> T awaitInbound(Queue<Object> inbound, Class<T> targetType, long timeoutMs) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            Object msg = inbound.poll();
            if (targetType.isInstance(msg)) {
                return targetType.cast(msg);
            }

            Thread.sleep(10L);
        }

        return fail("Timed out waiting for inbound " + targetType.getSimpleName());
    }

    private ProtoHandler<WebSocketMessage, WebSocketMessage> serverEventTap(Queue<Object> serverEvents) {
        return new ThroughProtoHandler<WebSocketMessage>() {
            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() instanceof WebSocketHandshakeEvent || event.getData() instanceof PongWebSocketEvent) {
                    serverEvents.offer(event.getData());
                }
                return true;
            }
        };
    }

    private ThroughProtoHandler<HttpObject> handshakeEventTap(Queue<Object> serverEvents) {
        return new ThroughProtoHandler<HttpObject>() {
            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() instanceof WebSocketHandshakeEvent) {
                    serverEvents.offer(event.getData());
                }
                return true;
            }
        };
    }

    @Test
    public void websocketOnlyServerAcceptsClientTextBinaryAndPingPong() throws Throwable {
        autoCloseNeta(neta -> {
            int port = findFreePort();
            Queue<Object> serverEvents = new ConcurrentLinkedQueue<>();

            neta.bind(new InetSocketAddress("127.0.0.1", port), ctx -> {
                ctx.addLast("http-server", new HttpServerDuplex());
                ctx.addLast("ws-server", new WebSocketServerHandshakeDuplex(WebSocketVersion.V13));
                ctx.addLast("ws-frame", new WebSocketFrameDuplex(WebSocketVersion.V13));
                ctx.addLast("ws-message", new WebSocketMessageDuplex());
                ctx.addLastDecoder("ws-events", serverEventTap(serverEvents));
            }, TcpProvider.newConfig());

            neta.subscribe(PlayLoad::isInbound, payload -> {
                Object data = payload.getData();
                if (!(data instanceof WebSocketMessage message)) {
                    return;
                }

                try {
                    if (message instanceof TextWebSocketMessage) {
                        String content = text(message.content().copy());
                        ((NetChannel) payload.getSource()).sendData(WebSocketUtils.textMessage(ascii("[Ack] " + content)));
                    } else if (message instanceof BinaryWebSocketMessage) {
                        ((NetChannel) payload.getSource()).sendData(WebSocketUtils.binaryMessage(message.content().copy()));
                    }
                } finally {
                    message.release();
                }
            });

            try (NetaWebSocketClientHarness client = NetaWebSocketClientHarness.connectSocketOnly(port)) {
                client.handshake(WS_PATH, 5000L);
                awaitInbound(serverEvents, WebSocketHandshakeEvent.class, 5000L);

                client.sendText("hello-real");
                NetaWebSocketClientHarness.WebSocketFrameView ack = client.awaitFrame(5000L);
                assertEquals(0x1, ack.opcode());
                assertEquals("[Ack] hello-real", ack.text());

                client.sendBinary("ABCD");
                NetaWebSocketClientHarness.WebSocketFrameView binaryAck = client.awaitFrame(5000L);
                assertEquals(0x2, binaryAck.opcode());
                assertEquals("ABCD", binaryAck.text());

                client.sendPing("ping-from-client");
                NetaWebSocketClientHarness.WebSocketFrameView pongAck = client.awaitFrame(5000L);
                assertEquals(0xA, pongAck.opcode());
                assertEquals("ping-from-client", pongAck.text());

                client.sendPong("pong-from-client");
                PongWebSocketEvent serverPong = awaitInbound(serverEvents, PongWebSocketEvent.class, 5000L);
                assertEquals("pong-from-client", serverPong.content().readString(serverPong.content().readableBytes(), StandardCharsets.US_ASCII));
                serverPong.release();
            }
        });
    }

    @Test
    public void websocketMixServerAcceptsClientTextBinaryAndPingPongAfterUpgrade() throws Throwable {
        autoCloseNeta(neta -> {
            int port = findFreePort();
            Queue<Object> serverEvents = new ConcurrentLinkedQueue<>();

            neta.bind(new InetSocketAddress("127.0.0.1", port), ctx -> {
                ctx.addLast("http-server", new HttpServerDuplex());

                final ProtoRoutingControl[] routingControl = new ProtoRoutingControl[1];
                ProtoRoutingBuilder<Object, Object> routing = ProtoHelper.typedRoutingAsDefault(BRANCH_HTTP, branchCtx -> {
                    branchCtx.addLast("ws-upgrade", new WebSocketServerUpgradeRouteDuplex(routingControl[0], WebSocketVersion.V13, HttpRouteKey.BRANCH_SOCKET));
                    branchCtx.addLastDecoder("ws-handshake-events", handshakeEventTap(serverEvents));
                    branchCtx.addLastDecoder("http-agg", new HttpRequestAggregator(1024 * 1024));
                }).branchByInitializer(HttpRouteKey.BRANCH_SOCKET, branchCtx -> {
                    branchCtx.addLast("ws-frame", new WebSocketFrameDuplex(WebSocketVersion.V13));
                    branchCtx.addLast("ws-message", new WebSocketMessageDuplex());
                    branchCtx.addLastDecoder("ws-events", serverEventTap(serverEvents));
                });
                routingControl[0] = routing.control();
                ctx.addLast("server-route", routing.build());
            }, TcpProvider.newConfig());

            neta.subscribe(PlayLoad::isInbound, payload -> {
                Object data = payload.getData();
                if (data instanceof FullHttpRequest request) {
                    try {
                        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ascii("[HTTP] hello-http"));
                        response.streamId(request.streamId());
                        response.setHeader(HttpHeaderNames.CONTENT_TYPE, "text/plain");
                        response.setHeader(HttpHeaderNames.CONTENT_LENGTH, String.valueOf(response.content().readableBytes()));
                        ((NetChannel) payload.getSource()).sendData(response);
                    } finally {
                        request.release();
                    }
                    return;
                }

                if (!(data instanceof WebSocketMessage message)) {
                    return;
                }

                try {
                    if (message instanceof TextWebSocketMessage) {
                        String content = text(message.content().copy());
                        ((NetChannel) payload.getSource()).sendData(WebSocketUtils.textMessage(ascii("[Ack] " + content)));
                    } else if (message instanceof BinaryWebSocketMessage) {
                        ((NetChannel) payload.getSource()).sendData(WebSocketUtils.binaryMessage(message.content().copy()));
                    }
                } finally {
                    message.release();
                }
            });

            try (NetaWebSocketClientHarness client = NetaWebSocketClientHarness.connectMixed(port)) {
                HttpResponseView httpResponse = client.sendHttpGet("/http-echo", 5000L);
                assertEquals(200, httpResponse.statusCode());
                assertEquals("[HTTP] hello-http", httpResponse.body());

                client.upgrade(WS_PATH, 5000L);

                client.sendText("hello-real");
                NetaWebSocketClientHarness.WebSocketFrameView ack = client.awaitFrame(5000L);
                assertEquals(0x1, ack.opcode());
                assertEquals("[Ack] hello-real", ack.text());

                client.sendBinary("ABCD");
                NetaWebSocketClientHarness.WebSocketFrameView binaryAck = client.awaitFrame(5000L);
                assertEquals(0x2, binaryAck.opcode());
                assertEquals("ABCD", binaryAck.text());

                client.sendPing("ping-from-client");
                NetaWebSocketClientHarness.WebSocketFrameView pongAck = client.awaitFrame(5000L);
                assertEquals(0xA, pongAck.opcode());
                assertEquals("ping-from-client", pongAck.text());

                client.sendPong("pong-from-client");
                PongWebSocketEvent serverPong = awaitInbound(serverEvents, PongWebSocketEvent.class, 5000L);
                assertEquals("pong-from-client", serverPong.content().readString(serverPong.content().readableBytes(), StandardCharsets.US_ASCII));
                serverPong.release();
            }
        });
    }
}
