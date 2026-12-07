/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.handshake;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHelper;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.routing.ProtoRoutingBuilder;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.websocket.WebSocketServerUpgradeRouteDuplex;
import net.hasor.neta.codec.http.websocket.WebSocketVersion;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketServerRouteBackpressureTest extends AbstractHttpTest {
    @Test
    public void ordinaryRequestsDrainThroughOneSlotWithoutWaitingForMoreInput() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("http", new HttpRequestDecoder());
                ProtoRoutingControl[] control = new ProtoRoutingControl[1];
                ProtoRoutingBuilder<Object, Object> routing = ProtoHelper.typedRoutingAsDefault("http", branch -> {
                    ProtoConfig bounded = new ProtoConfig();
                    bounded.setRcvSlotSize(1);
                    branch.addLast("upgrade", bounded, new WebSocketServerUpgradeRouteDuplex(control[0], WebSocketVersion.V13, "ws"));
                    branch.addLastDecoder("aggregate", bounded, new HttpRequestAggregator());
                }).branchByInitializer("ws", branch -> {
                });
                control[0] = routing.control();
                ctx.addLast("route", routing.build());
            }, VrtSoConfig.asServer());

            List<FullHttpRequest> received = receiveAndIntBound(pipe, ascii(("POST /body HTTP/1.1\r\n" + "Host: example.test\r\nContent-Length: 3\r\nX-Extra: value\r\n\r\nabc").repeat(2)));

            try {
                assertTrue(pipe.channelInboundErrors().isEmpty());
                assertEquals(2, received.size());
                for (FullHttpRequest request : received) {
                    assertEquals("value", request.getString("X-Extra"));
                    assertEquals("abc", request.content().readString(3, java.nio.charset.StandardCharsets.US_ASCII));
                }
            } finally {
                free(received);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void bufferedHeadersResumeWhenTheMainInputQueueIsAlreadyEmpty() throws Throwable {
        autoCloseNeta(neta -> {
            ProtoContext[] context = new ProtoContext[1];
            ProtoRoutingBuilder<Object, Object> routing = ProtoHelper.typedRoutingAsDefault("http", ctx -> {
            });
            WebSocketServerUpgradeRouteDuplex bridge = new WebSocketServerUpgradeRouteDuplex(routing.control(), WebSocketVersion.V13, "ws") {
                @Override
                public void onInit(String name, int rcvSize, int sndSize, ProtoContext ctx) throws Throwable {
                    super.onInit(name, rcvSize, sndSize, ctx);
                    context[0] = ctx;
                }
            };

            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("upgrade", bridge), VrtSoConfig.asServer());
            ProtoQueue<HttpObject> input = new ProtoQueue<>(8);
            ProtoQueue<HttpObject> output = new ProtoQueue<>(1);
            ProtoQueue<HttpObject> send = new ProtoQueue<>(8);

            HttpObject[] parts = { new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/"), new DefaultHttpHeaders().setHeader("Host", "example.test"), new DefaultLastHttpHeaders() };

            try {
                input.offerMessage(parts);
                for (HttpObject expected : parts) {
                    assertEquals(ProtoStatus.Next, bridge.onMessage(context[0], true, input, output, send, send));
                    assertSame(expected, output.takeMessage());
                    expected.release();
                }
                assertFalse(input.hasMore());
            } finally {
                input.clearAndRelease();
                output.clearAndRelease();
                send.clearAndRelease();
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void closingReleasesTheIncompleteRequestHead() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicInteger releases = new AtomicInteger();
            HttpRequest incomplete = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/") {
                @Override
                public void release() {
                    super.release();
                    releases.incrementAndGet();
                }
            };
            ProtoConfig bounded = new ProtoConfig();
            bounded.setRcvSlotSize(1);
            ProtoRoutingBuilder<Object, Object> routing = ProtoHelper.typedRoutingAsDefault("http", ctx -> {
            });
            WebSocketServerUpgradeRouteDuplex bridge = new WebSocketServerUpgradeRouteDuplex(routing.control(), WebSocketVersion.V13, "ws");
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("upgrade", bounded, bridge), VrtSoConfig.asServer());

            try {
                assertTrue(receiveAndIntBound(pipe, incomplete).isEmpty());
                assertTrue(pipe.channelInboundErrors().isEmpty());
                assertFalse(pipe.channel().isReadBackpressured());
                assertEquals(0, releases.get());
            } finally {
                pipe.channel().closeNow();
            }
            assertEquals(1, releases.get());
        });
    }
}
