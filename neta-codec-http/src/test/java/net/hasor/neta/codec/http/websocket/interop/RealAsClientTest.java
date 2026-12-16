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
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.routing.ProtoRoutingBuilder;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.websocket.EmbeddedWebSocketServer;
import net.hasor.neta.codec.http.real.websocket.MixedHttpWebSocketPeerServer;
import net.hasor.neta.codec.http.routing.HttpRouteKey;
import net.hasor.neta.codec.http.websocket.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class RealAsClientTest extends AbstractWebSocketTest {
    private static final String BRANCH_HTTP = "http";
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
        while (System.nanoTime() - deadline < 0) {
            Object msg = inbound.poll();
            if (targetType.isInstance(msg)) {
                return targetType.cast(msg);
            }

            Thread.sleep(10L);
        }

        return fail("Timed out waiting for inbound " + targetType.getSimpleName());
    }

    private ProtoHandler<WebSocketMessage, WebSocketMessage> inboundEventTap(Queue<Object> inbound) {
        return new ThroughProtoHandler<WebSocketMessage>() {
            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() != null) {
                    inbound.offer(event.getData());
                }
                return true;
            }
        };
    }

    @Test
    public void socketOnlyByManualHandshakeClient() throws Throwable {
        autoCloseNeta(neta -> {
            try (EmbeddedWebSocketServer server = new EmbeddedWebSocketServer(0)) {
                server.start();
                server.awaitStarted();
                int port = server.getPort();

                Queue<Object> inbound = new ConcurrentLinkedQueue<>();
                NetChannel channel = neta.connectSync(new InetSocketAddress("127.0.0.1", port), ctx -> {
                    ctx.addLast("http-client", new HttpClientDuplex());
                    ctx.addLast("ws-client", new WebSocketClientHandshakeDuplex(WebSocketVersion.V13));
                    ctx.addLast("ws-frame", new WebSocketFrameDuplex(WebSocketVersion.V13));
                    ctx.addLast("ws-message", new WebSocketMessageDuplex());
                    ctx.addLastDecoder("ws-event-tap", inboundEventTap(inbound));
                }, TcpProvider.newConfig());
                channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, d -> {
                    if (d.getData() != null) {
                        inbound.offer(d.getData());
                    }
                });

                FullHttpRequest handshake = WebSocketUtils.createHandshake(WebSocketVersion.V13, "ws://127.0.0.1:" + port + "/chat");
                channel.sendData(handshake, "ws-client").get();
                assertTrue(waitUntil(() -> WebSocketUtils.isReady(channel), 5000L));
                server.awaitOpen();

                channel.fireEvent(PingWebSocketEvent.class, WebSocketUtils.pingEvent(ascii("ping-manual")));
                PongWebSocketEvent pong = awaitInbound(inbound, PongWebSocketEvent.class, 5000L);
                assertEquals("ping-manual", pong.content().readString(pong.content().readableBytes(), StandardCharsets.US_ASCII));
                pong.release();

                channel.sendData(WebSocketUtils.textMessage(ascii("hello-real"))).get();
                server.awaitTextMessage();
                assertEquals("hello-real", server.receivedText());

                WebSocketMessage ack = awaitInbound(inbound, WebSocketMessage.class, 5000L);
                assertInstanceOf(TextWebSocketMessage.class, ack);
                assertEquals("[Ack] hello-real", text(ack.content().copy()));
                ack.release();
            }
        });
    }

    @Test
    public void socketOnlyByAutoHandshakeClient() throws Throwable {
        autoCloseNeta(neta -> {
            try (EmbeddedWebSocketServer server = new EmbeddedWebSocketServer(0)) {
                server.start();
                server.awaitStarted();
                int port = server.getPort();

                Queue<Object> inbound = new ConcurrentLinkedQueue<>();
                NetChannel channel = neta.connectSync(new InetSocketAddress("127.0.0.1", port), ctx -> {
                    ctx.addLast("http-client", new HttpClientDuplex());
                    ctx.addLast("ws-client", new WebSocketClientHandshakeDuplex(WebSocketVersion.V13, new WebSocketAutoHandshakeConfig("ws://127.0.0.1:" + port + "/chat")));
                    ctx.addLast("ws-frame", new WebSocketFrameDuplex(WebSocketVersion.V13));
                    ctx.addLast("ws-message", new WebSocketMessageDuplex());
                    ctx.addLastDecoder("ws-event-tap", inboundEventTap(inbound));
                }, TcpProvider.newConfig());
                channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, d -> {
                    if (d.getData() != null) {
                        inbound.offer(d.getData());
                    }
                });

                assertTrue(waitUntil(() -> WebSocketUtils.isReady(channel), 5000L));
                server.awaitOpen();

                channel.fireEvent(PingWebSocketEvent.class, WebSocketUtils.pingEvent(ascii("ping-auto")));
                PongWebSocketEvent pong = awaitInbound(inbound, PongWebSocketEvent.class, 5000L);
                assertEquals("ping-auto", pong.content().readString(pong.content().readableBytes(), StandardCharsets.US_ASCII));
                pong.release();

                channel.sendData(WebSocketUtils.textMessage(ascii("hello-real"))).get();
                server.awaitTextMessage();
                assertEquals("hello-real", server.receivedText());

                WebSocketMessage ack = awaitInbound(inbound, WebSocketMessage.class, 5000L);
                assertInstanceOf(TextWebSocketMessage.class, ack);
                assertEquals("[Ack] hello-real", text(ack.content().copy()));
                ack.release();
            }
        });
    }

    @Test
    public void mixByManualHandshakeClient() throws Throwable {
        autoCloseNeta(neta -> {
            try (MixedHttpWebSocketPeerServer server = new MixedHttpWebSocketPeerServer()) {
                server.start();
                server.awaitStarted();
                int port = server.getPort();

                Queue<Object> inbound = new ConcurrentLinkedQueue<>();
                NetChannel channel = neta.connectSync(new InetSocketAddress("127.0.0.1", port), ctx -> {
                    ctx.addLast("http-client", new HttpClientDuplex());
                    final ProtoRoutingControl[] routingControl = new ProtoRoutingControl[1];
                    ProtoRoutingBuilder<Object, Object> routing = ProtoHelper.typedRoutingAsDefault(BRANCH_HTTP, branchCtx -> {
                        branchCtx.addLast("ws-over-http", new WebSocketClientUpgradeRouteDuplex(routingControl[0], WebSocketVersion.V13, HttpRouteKey.BRANCH_SOCKET));
                        branchCtx.addLastDecoder("resp-agg", new HttpResponseAggregator());
                    }).branchByInitializer(HttpRouteKey.BRANCH_SOCKET, branchCtx -> {
                        branchCtx.addLast("ws-frame", new WebSocketFrameDuplex(WebSocketVersion.V13));
                        branchCtx.addLast("ws-message", new WebSocketMessageDuplex());
                        branchCtx.addLastDecoder("ws-event-tap", inboundEventTap(inbound));
                    });
                    routingControl[0] = routing.control();
                    ctx.addLast("client-route", routing.build());
                }, TcpProvider.newConfig());
                channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, d -> {
                    if (d.getData() != null) {
                        inbound.offer(d.getData());
                    }
                });

                // Exercise HTTP before upgrading this same connection.
                DefaultFullHttpRequest httpRequest = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/http-echo");
                httpRequest.setHeader(HttpHeaderNames.HOST, "127.0.0.1:" + port);
                httpRequest.setHeader(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
                channel.sendData(httpRequest, "http-client").get();

                FullHttpResponse httpResponse = awaitInbound(inbound, FullHttpResponse.class, 5000L);
                assertEquals(HttpStatus.OK, httpResponse.status());
                assertEquals("[HTTP] hello-http", text(httpResponse.content().retain()));
                httpResponse.release();
                server.awaitHttpRequest();

                assertEquals("GET", server.httpRequestMethod());
                assertEquals("/http-echo", server.httpRequestPath());

                // Send the upgrade as separate HTTP objects on the existing connection.
                FullHttpRequest handshake = WebSocketUtils.createHandshake(WebSocketVersion.V13, "ws://127.0.0.1:" + port + "/chat");
                channel.sendData(new DefaultHttpRequest(handshake.protocolVersion(), handshake.method(), handshake.uri())).get();
                channel.sendData(new DefaultLastHttpHeaders(handshake)).get();
                channel.sendData(new DefaultLastHttpContent(ByteBuf.EMPTY)).get();
                handshake.release();
                assertTrue(waitUntil(() -> WebSocketUtils.isReady(channel), 5000L));
                server.awaitOpen();

                channel.fireEvent(PingWebSocketEvent.class, WebSocketUtils.pingEvent(ascii("ping-mixed")));
                PongWebSocketEvent pong = awaitInbound(inbound, PongWebSocketEvent.class, 5000L);
                assertEquals("ping-mixed", pong.content().readString(pong.content().readableBytes(), StandardCharsets.US_ASCII));
                pong.release();

                channel.sendData(WebSocketUtils.textMessage(ascii("hello-real"))).get();
                server.awaitTextMessage();
                assertEquals("hello-real", server.receivedText());

                WebSocketMessage ack = awaitInbound(inbound, WebSocketMessage.class, 5000L);
                assertInstanceOf(TextWebSocketMessage.class, ack);
                assertEquals("[Ack] hello-real", text(ack.content().copy()));
                ack.release();
            }
        });
    }
}
