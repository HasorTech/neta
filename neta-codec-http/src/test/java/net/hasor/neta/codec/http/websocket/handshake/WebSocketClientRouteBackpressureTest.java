/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.websocket.handshake;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoRoutingDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.routing.ProtoRoutingMode;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.websocket.WebSocketClientUpgradeRouteDuplex;
import net.hasor.neta.codec.http.websocket.WebSocketVersion;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class WebSocketClientRouteBackpressureTest extends AbstractHttpTest {
    private static WebSocketClientUpgradeRouteDuplex newBridge() {
        var routing = new ProtoRoutingDuplex<HttpObject, HttpObject>(ProtoRoutingMode.STATIC, (ctx, input, output) -> "http");
        return new WebSocketClientUpgradeRouteDuplex(routing.getControl(), WebSocketVersion.V13, "ws");
    }

    @Test
    public void oneSlotDrainsTheRequestHeadWithoutAnotherSend() throws Throwable {
        autoCloseNeta(neta -> {
            ProtoConfig bounded = new ProtoConfig();
            bounded.setSndSlotSize(1);
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("wire", bounded, new ThroughProtoHandler<HttpObject>() {
                });
                ctx.addLast("upgrade", bounded, newBridge());
            }, VrtSoConfig.asClient());

            // 路由未定时不提前透传请求头。
            HttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/chat");
            HttpHeaders headers = new DefaultHttpHeaders().setHeader("Host", "example.test");
            pipe.channel().sendData(request).get(3, TimeUnit.SECONDS);
            pipe.channel().sendData(headers).get(3, TimeUnit.SECONDS);
            assertTrue(pipe.channelOutbound().isEmpty());

            // 请求头结束后，上游已空。下游每次只释放一个槽位。
            pipe.channel().sendData(new DefaultLastHttpHeaders()).get(3, TimeUnit.SECONDS);
            List<HttpObject> sent = drainQueue(pipe.channelOutbound());
            try {
                assertTrue(pipe.channelOutboundErrors().isEmpty());
                assertEquals(3, sent.size());
                assertEquals("/chat", assertInstanceOf(HttpRequest.class, sent.get(0)).uri());
                assertEquals("example.test", assertInstanceOf(HttpHeaders.class, sent.get(1)).getString("Host"));
                assertInstanceOf(LastHttpHeaders.class, sent.get(2));
            } finally {
                free(sent);
            }
        });
    }

    @Test
    public void deferredOrdinaryHeadersAreForwardedBeforeTheBody() throws Throwable {
        autoCloseNeta(neta -> {
            var bridge = newBridge();
            ProtoContext[] context = new ProtoContext[1];
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                context[0] = ctx;
                ctx.addLast("upgrade", bridge);
            }, VrtSoConfig.asClient());

            ProtoQueue<HttpObject> input = new ProtoQueue<>(3);
            ProtoQueue<HttpObject> output = new ProtoQueue<>(1);
            ProtoQueue<HttpObject> unused = new ProtoQueue<>(1);
            try {
                HttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/");
                HttpHeaders headers = new DefaultLastHttpHeaders();
                LastHttpContent body = new DefaultLastHttpContent(ascii("abc"));
                input.offerMessage(new HttpObject[] { request, headers, body });
                output.offerMessage(HttpObjectUtils.newLastContent());

                // 下游已满，头部必须暂存，正文仍在输入队列。
                assertEquals(ProtoStatus.Next, bridge.onMessage(context[0], false, unused, unused, input, output));
                assertSame(body, input.peekMessage());
                assertEquals(1, output.queueSize());
                output.takeMessage().release();

                assertEquals(ProtoStatus.Next, bridge.onMessage(context[0], false, unused, unused, input, output));
                assertSame(request, output.peekMessage());
                output.takeMessage().release();

                assertEquals(ProtoStatus.Next, bridge.onMessage(context[0], false, unused, unused, input, output));
                assertSame(body, input.peekMessage());
                assertSame(headers, output.peekMessage());
                output.takeMessage().release();

                assertEquals(ProtoStatus.Next, bridge.onMessage(context[0], false, unused, unused, input, output));
                assertSame(body, output.peekMessage());
                assertFalse(input.hasMore());
            } finally {
                input.clearAndRelease();
                output.clearAndRelease();
                unused.clearAndRelease();
                pipe.channel().closeNow();
            }
        });
    }
}
