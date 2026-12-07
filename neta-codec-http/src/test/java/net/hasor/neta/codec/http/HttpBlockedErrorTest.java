/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "first={0}, routed={1}, oneSlot={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpBlockedErrorTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
            for (boolean routed : new boolean[] { false, true }) {
                for (boolean oneSlot : new boolean[] { false, true }) {
                    result.add(new Object[] { version, routed, oneSlot });
                }
            }
        }

        return result;
    }

    private final HttpVersion firstVersion;
    private final boolean     routed;
    private final boolean     oneSlot;

    public HttpBlockedErrorTest(HttpVersion firstVersion, boolean routed, boolean oneSlot) {
        this.firstVersion = firstVersion;
        this.routed = routed;
        this.oneSlot = oneSlot;
    }

    @Test
    public void eofErrorWaitsWithoutSpinningThenResumesAfterConsumerDrains() throws Throwable {
        this.verify(false);
    }

    @Test
    public void forceCloseReleasesTheBlockedPrefixAndError() throws Throwable {
        this.verify(true);
    }

    private void verify(boolean forceClose) throws Throwable {
        autoCloseNeta(neta -> {
            PrefixGate gate = new PrefixGate();
            ProtoInitializer initialize = ctx -> {
                ProtoConfig gateLimit = new ProtoConfig();
                gateLimit.setRcvSlotSize(8);
                ProtoConfig aggregateLimit = new ProtoConfig();
                if (this.oneSlot) {
                    aggregateLimit.setRcvSlotSize(1);
                    aggregateLimit.setSndSlotSize(1);
                }
                ctx.addLast("http", new HttpServerDuplex());
                ctx.addLastDecoder("gate", gateLimit, gate);
                ctx.addLastDecoder("aggregate", aggregateLimit, new HttpRequestAggregator(16));
            };
            if (this.routed) {
                ProtoInitializer branch = initialize;
                initialize = ctx -> {
                    ProtoRoutingDuplex<Object, Object> route = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<Object, Object>) (context, src, dst) -> "http");
                    route.addBranch("http", branch);
                    ctx.addLast("route", route);
                };
            }
            VirtualPipe pipe = openVirtualPipe(neta, initialize, VrtSoConfig.asServer());
            ByteBuf input = ascii("GET /first " + this.firstVersion + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n" + "POST /second HTTP/1.1\r\nHost: localhost\r\nContent-Length: 8\r\n\r\nabc");
            List<HttpObject> requests = new ArrayList<>();

            try {
                requests.addAll(receiveAndIntBound(pipe, input));
                assertEquals(1, requests.size());
                assertEquals("/first", ((HttpRequest) requests.get(0)).uri());

                free(requests);
                requests.clear();
                assertTrue(gate.waiting > 0, "second request must remain in the middleware queue");
                pipe.channel().notifyInputClosed();

                assertFalse(pipe.channel().isClose());
                assertEquals("", text(drainQueue(pipe.channelOutbound())));

                FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ByteBuf.EMPTY);
                response.setHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
                String first = text(sendAndOutBound(pipe, response));
                assertFalse(gate.forcedOpen, "receive recovery kept retrying a blocked consumer");
                assertEquals("HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n", first);
                assertFalse(pipe.channel().isClose(), "EOF error bypassed the blocked request prefix");
                int passes = gate.passes;
                for (int i = 0; i < 3; i++) {
                    TestReceiveEvent.publish(gate.context);
                    assertFalse(gate.forcedOpen);
                    assertFalse(pipe.channel().isClose());
                    assertEquals("", text(drainQueue(pipe.channelOutbound())));
                }

                assertTrue(gate.passes - passes < 20, "blocked recovery must stay bounded");
                if (forceClose) {
                    pipe.channel().closeNow();
                    assertEquals("", text(drainQueue(pipe.channelOutbound())));
                } else {
                    gate.open = true;
                    TestReceiveEvent.publish(gate.context);

                    assertNull(gate.context.context(HttpContextImpl.class).req.pendingError, "error remained in the decoder after draining");
                    assertTrue(waitUntil(() -> !pipe.channelOutbound().isEmpty(), 1000), "rejection was not written");

                    String rejection = text(drainQueue(pipe.channelOutbound()));
                    assertTrue(rejection.startsWith("HTTP/1.1 400 "), "error did not resume after draining: " + rejection);
                    assertEquals(rejection.indexOf("HTTP/1.1"), rejection.lastIndexOf("HTTP/1.1"));
                    assertTrue(pipe.channel().isClose());
                }

                assertTrue(pipe.channelInbound().isEmpty());
                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                free(requests);
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
                assertEquals(0, input.refCnt());
            }
        });
    }

    private static final class PrefixGate implements ProtoHandler<HttpObject, HttpObject> {
        private ProtoContext context;
        private boolean      firstComplete;
        private boolean      open;
        private boolean      forcedOpen;
        private int          passes;
        private int          waiting;

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
            this.context = context;
            if (++this.passes > 100 && !this.open) {
                // Let a regressing busy loop finish so the test reports a failure without hanging.
                this.forcedOpen = true;
                this.open = true;
            }
            while ((!this.firstComplete || this.open) && src.hasMore() && dst.hasSlot()) {
                HttpObject object = src.takeMessage();
                dst.offerMessage(object);
                this.firstComplete |= object instanceof LastHttpContent;
            }
            this.waiting = src.queueSize();
            return ProtoStatus.Next;
        }
    }
}
