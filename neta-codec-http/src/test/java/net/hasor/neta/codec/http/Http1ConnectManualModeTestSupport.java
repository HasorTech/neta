/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import static org.junit.jupiter.api.Assertions.*;

abstract class Http1ConnectManualModeTestSupport extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { false, true }, new Object[] { true, false }, new Object[] { true, true });
    }

    private final boolean oneSlot;

    private final boolean separate;

    Http1ConnectManualModeTestSupport(boolean oneSlot, boolean separate) {
        this.oneSlot = oneSlot;
        this.separate = separate;
    }

    void verifyQueuedPartialSwitch(boolean eof) throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean outbound : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager, true, true)) {
                    h.connect("close");
                    h.decodedBlocked = true;
                    ByteBuf partial = ascii("HTTP/1.1 407 Proxy Authentication Required\r\n");
                    h.pipe.channel().receiveData(partial);

                    assertTrue(h.decodedObserved);
                    assertTrue(h.pipe.channelInbound().isEmpty());
                    h.publicMode(true, outbound);
                    h.decodedBlocked = false;
                    TestReceiveEvent.publish(h.context);
                    if (eof) {
                        h.pipe.channel().notifyInputClosed();
                        h.pipe.channel().close().get(5, TimeUnit.SECONDS);
                        assertTrue(h.pipe.channelInbound().isEmpty());
                    } else {
                        java.util.List<HttpObject> received = receiveAndIntBound(h.pipe, ascii("opaque"));
                        try {
                            assertEquals(1, received.size(), "lost opaque input after queued HTTP parts: " + h.pipe.channelInboundErrors());
                            assertInstanceOf(HttpByteBuf.class, received.get(0));
                            assertEquals(7, received.get(0).streamId());
                            assertEquals("opaque", ((HttpByteBuf) received.get(0)).content().getString(0, 6, StandardCharsets.US_ASCII));
                        } finally {
                            free(received);
                        }
                    }

                    assertEquals(0, partial.refCnt());
                    assertTrue(h.pipe.channelInboundErrors().isEmpty(), h.pipe.channelInboundErrors().toString());
                    assertTrue(h.pipe.channelOutboundErrors().isEmpty(), h.pipe.channelOutboundErrors().toString());
                }
            }
        });
    }

    final class Harness implements AutoCloseable {
        final VirtualPipe            pipe;
        final HttpRequestEncoder     encoder    = new HttpRequestEncoder();
        final HttpClientDuplex       duplex     = new HttpClientDuplex();
        final HttpResponseAggregator aggregator = new HttpResponseAggregator();
        final int                    capacity   = oneSlot ? 1 : 16;
        ProtoContext context;
        boolean      blocked;
        boolean      decodedBlocked;
        boolean      decodedObserved;

        Harness(NetManager manager) throws Throwable {
            this(manager, false);
        }

        Harness(NetManager manager, boolean aggregate) throws Throwable {
            this(manager, aggregate, false);
        }

        Harness(NetManager manager, boolean aggregate, boolean gateDecoded) throws Throwable {
            this.pipe = openVirtualPipe(manager, ctx -> {
                ProtoConfig limits = new ProtoConfig();
                limits.setRcvSlotSize(this.capacity);
                if (oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                if (separate) {
                    ctx.addLastEncoder("request", limits, this.encoder);
                    ctx.addLastDecoder("response", limits, new HttpResponseDecoder());
                } else {
                    ctx.addLast("http", limits, this.duplex);
                }
                if (gateDecoded) {
                    ctx.addLastDecoder("decoded-gate", limits, (ProtoHandler<HttpObject, HttpObject>) (c, src, dst) -> {
                        if (this.decodedBlocked) {
                            this.decodedObserved |= src.hasMore();
                            return ProtoStatus.Next;
                        }

                        while (src.hasMore() && dst.hasSlot())
                            assertTrue(dst.offerMessage(src.takeMessage()));

                        return ProtoStatus.Next;
                    });
                }
                if (aggregate) {
                    ctx.addLastDecoder("aggregate", limits, this.aggregator);
                }
                ctx.addLastDecoder("capture-context", limits, new ProtoHandler<HttpObject, HttpObject>() {
                    @Override
                    public void onInit(String name, int size, ProtoContext initialized) {
                        context = initialized;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                        if (blocked) {
                            return ProtoStatus.Next;
                        }

                        while (src.hasMore() && dst.hasSlot())
                            assertTrue(dst.offerMessage(src.takeMessage()));

                        return ProtoStatus.Next;
                    }
                });
            }, VrtSoConfig.asClient());
        }

        HttpContextImpl state() {
            return pipe.channel().findProtoContext(HttpContextImpl.class);
        }

        String connect(String close) throws Throwable {
            FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.CONNECT, "target.example:443", ByteBuf.EMPTY);
            request.addHeader("host", "target.example:443");
            if (close != null) {
                request.addHeader("connection", close);
            }
            return send(request);
        }

        String send(HttpObject object) throws Throwable {
            return text(sendAndOutBound(pipe, object));
        }

        void receive(String bytes) throws Throwable {
            free(receiveAndIntBound(pipe, ascii(bytes)));
        }

        void mode(boolean enabled) throws Throwable {
            SoEvent event = SoEventObject.of(pipe.channel(), HttpThroughEvent.class, new HttpThroughEvent(enabled, 7));
            if (separate) {
                encoder.onEvent(context, event);
            } else {
                duplex.onEvent(context, event, false);
            }
        }

        void publicMode(boolean enabled, boolean outbound) throws Throwable {
            HttpThroughEvent event = new HttpThroughEvent(enabled, 7);
            if (outbound) {
                context.fireEventSnd(HttpThroughEvent.class, event);
            } else {
                pipe.channel().fireEvent(HttpThroughEvent.class, event);
            }
        }

        void assertRejectedEvent(boolean outbound) {
            java.util.List<Throwable> errors = drainQueue(outbound ? pipe.channelOutboundErrors() : pipe.channelInboundErrors());
            assertEquals(1, errors.size(), errors.toString());
            Throwable reason = errors.get(0);
            while (reason.getCause() != null)
                reason = reason.getCause();

            assertInstanceOf(HttpProtocolStateException.class, reason, reason.toString());
        }

        void rejectReset() throws Throwable {
            boolean transparent = state().isTransparentMode();
            boolean requestTransparent = state().isRequestTransparent();

            for (boolean enabled : new boolean[] { false, true }) {
                assertThrows(HttpProtocolStateException.class, () -> state().switchTransparentMode(enabled, 7));
                assertThrows(HttpProtocolStateException.class, () -> mode(enabled));
                assertEquals(transparent, state().isTransparentMode());
                assertEquals(requestTransparent, state().isRequestTransparent());
            }
        }

        void raw() throws Throwable {
            String expected = "GET /opaque HTTP/1.1\r\n\r\n";
            ByteBuf content = ByteBuf.wrap(expected.getBytes(StandardCharsets.US_ASCII));
            assertEquals(expected, send(DefaultHttpByteBuf.newInstance(content, 7)));
        }

        @Override
        public void close() {
            pipe.channel().closeNow();
            free(drainQueue(pipe.channelInbound()));
            free(drainQueue(pipe.channelOutbound()));
        }
    }
}
