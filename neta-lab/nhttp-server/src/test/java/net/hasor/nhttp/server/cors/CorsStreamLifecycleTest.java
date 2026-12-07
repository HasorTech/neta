/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.cors;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEventObject;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class CorsStreamLifecycleTest extends AbstractHttpTest {
    private final InputEndTestSupport eofDriver = new InputEndTestSupport();

    @Test
    public void resetBeforeFirstReceiveDiscardsQueuedInputAndPreservesSiblingOrder() throws Throwable {
        CorsHandler handler = new CorsHandler(CorsConfig.builder().allowAnyOrigin().build());
        ProtoQueue<HttpObject> src = new ProtoQueue<>(3);
        ProtoQueue<Object> dst = new ProtoQueue<>(3);
        ByteBuf body = ByteBuf.wrap(new byte[] { 1, 2, 3 });
        HttpObject first = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/first").streamId(1);
        HttpObject cancelled = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/cancelled", body.retain()).streamId(3);
        HttpObject last = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/last").streamId(5);
        Http2ResetEvent reset = new Http2ResetEvent(3, Http2ErrorCode.CANCEL).remote(true);

        try {
            src.offerMessage(first);
            src.offerMessage(cancelled);
            src.offerMessage(last);
            assertTrue(handler.onEvent(null, SoEventObject.of(null, Http2ResetEvent.class, reset)));
            handler.onMessage(null, src, dst);

            assertEquals(1, body.refCnt(), "cancelled queued body is released before dispatch");
            assertEquals(2, dst.queueSize());
            assertSame(first, dst.takeMessage());
            first.release();
            assertSame(last, dst.takeMessage());
            last.release();

            assertFalse(src.hasMore());
            assertEquals(3, src.slotSize());
            assertTrue(src.queueNames().isEmpty(), "temporary discard view must be removed");
        } finally {
            handler.onClose(null);
            src.clearAndRelease();
            dst.clearAndRelease();
            reset.release();
            while (body.refCnt() > 1)
                body.release();
            body.release();
        }
    }

    @Test
    public void resetBurstsDoNotAffectLaterHandlerInputAfterTheFirstReceive() throws Throwable {
        for (int batch = 0; batch < 8; batch++) {
            CorsHandler handler = new CorsHandler(CorsConfig.builder().allowAnyOrigin().build());
            ProtoQueue<HttpObject> src = new ProtoQueue<>(1);
            ProtoQueue<Object> dst = new ProtoQueue<>(1);
            long firstStreamId = 1 + 256L * batch;

            try {
                for (int i = 0; i < 128; i++) {
                    Http2ResetEvent reset = new Http2ResetEvent(firstStreamId + 2L * i, Http2ErrorCode.CANCEL).remote(true);
                    try {
                        handler.onEvent(null, SoEventObject.of(null, Http2ResetEvent.class, reset));
                    } finally {
                        reset.release();
                    }
                }

                handler.onMessage(null, src, dst);
                assertTrue(src.queueNames().isEmpty());

                // This drives the CORS handler in isolation. Reusing IDs probes its temporary
                // discard filter, while the HTTP/2 decoder enforces wire stream ID rules.
                for (int i = 0; i < 128; i++) {
                    long streamId = firstStreamId + 2L * i;
                    HttpObject request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/").streamId(streamId);
                    assertTrue(src.offerMessage(request));
                    handler.onMessage(null, src, dst);
                    HttpObject output = (HttpObject) dst.takeMessage();
                    try {
                        assertSame(request, output, "discard filter survived the first receive callback for stream " + streamId);
                        assertTrue(src.queueNames().isEmpty());
                    } finally {
                        if (output != null) {
                            output.release();
                        }
                    }
                }
            } finally {
                handler.onClose(null);
                src.clearAndRelease();
                dst.clearAndRelease();
            }
        }
    }

    @Test
    public void resetReleasesPendingBodyWithoutTouchingDeliveredOutput() throws Throwable {
        autoCloseNeta(manager -> {
            ByteBuf body = ByteBuf.wrap(new byte[] { 1, 2, 3 });
            try (Harness h = new Harness(manager, 1)) {
                h.dst.offerMessage("delivered");
                h.src.offerMessage(new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/", body.retain()).streamId(3));
                h.handler.onMessage(h.context, h.src, h.dst);
                assertEquals(2, body.refCnt());
                h.event(new Http2ResetEvent(3, Http2ErrorCode.CANCEL).remote(true));
                assertEquals(1, body.refCnt(), "reset releases only the handler's reference");
                h.event(new Http2ResetEvent(3, Http2ErrorCode.CANCEL).remote(true));

                assertEquals(1, body.refCnt(), "repeated reset is idempotent");
                assertEquals("delivered", h.dst.takeMessage());
                h.handler.onMessage(h.context, h.src, h.dst);
                assertFalse(h.dst.hasMore());
            } finally {
                while (body.refCnt() > 1)
                    body.release();
                body.release();
            }
        });
    }

    @Test
    public void resetClearsOnlyMatchingUnfinishedHeaders() throws Throwable {
        verifyPartial("reset");
    }

    @Test
    public void localGoawayPreservesPublishedRequestsWithinTheBoundary() throws Throwable {
        verifyPartial("local");
    }

    @Test
    public void remoteGoawayDoesNotDiscardClientInitiatedRequests() throws Throwable {
        verifyPartial("remote");
    }

    private void verifyPartial(String mode) throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager, 16)) {
                DefaultHttpHeaders first = h.partial(1);
                DefaultHttpHeaders second = h.partial(3);

                try {
                    boolean reset = StringUtils.equals(mode, "reset");
                    if (reset) {
                        h.event(new Http2ResetEvent(3, Http2ErrorCode.CANCEL).remote(true));
                    } else {
                        boolean local = StringUtils.equals(mode, "local");
                        h.event(new Http2GoawayEvent(0, local ? 3 : 0, Http2ErrorCode.NO_ERROR, null).remote(!local));
                    }

                    assertEquals(1, first.headerSize(), "accepted sibling survives");
                    assertEquals(reset ? 0 : 1, second.headerSize(), "direction and last-stream boundary");
                    h.src.offerMessage(new DefaultLastHttpHeaders().streamId(1));
                    h.handler.onMessage(h.context, h.src, h.dst);
                    assertEquals(3, h.dst.queueSize());
                    while (h.dst.hasMore()) {
                        HttpObject output = (HttpObject) h.dst.takeMessage();
                        assertEquals(1, output.streamId());
                        output.release();
                    }
                } finally {
                    first.release();
                    second.release();
                }
            }
        });
    }

    @Test
    public void resetEndsPreflightBodyDiscardingWithoutRequiringEof() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager, 16)) {
                h.src.offerMessage(new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.OPTIONS, "/").streamId(3));
                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                headers.streamId(3);
                headers.setHeader(HttpHeaderNames.ORIGIN, "https://example.test");
                headers.setHeader(HttpHeaderNames.ACCESS_CONTROL_REQUEST_METHOD, "POST");
                h.src.offerMessage(headers);
                h.handler.onMessage(h.context, h.src, h.dst);
                h.dst.clearAndRelease();
                h.event(new Http2ResetEvent(3, Http2ErrorCode.CANCEL).remote(true));

                assertEquals(ProtoStatus.Next, eofDriver.process(h.handler, h.context, h.src, h.dst));
                assertTrue(eofDriver.isComplete(h.handler));
            }
        });
    }

    private class Harness implements AutoCloseable {
        private final ProtoQueue<HttpObject> src = new ProtoQueue<>(16);
        private final ProtoQueue<Object>     dst;
        private final CorsHandler            handler;
        private final VirtualPipe            pipe;
        private       ProtoContext           context;

        private Harness(NetManager manager, int capacity) throws Throwable {
            this.dst = new ProtoQueue<>(capacity);
            this.handler = new CorsHandler(CorsConfig.builder().allowAnyOrigin().build()) {
                @Override
                public void onInit(String name, int size, ProtoContext ctx) {
                    context = ctx;
                }
            };
            this.pipe = openVirtualPipe(manager, stack -> {
                stack.addLast("http2", new Http2ObjectDuplex(true));
                stack.addLastDecoder("cors", this.handler);
            }, VrtSoConfig.asServer());
            assertNotNull(this.context.context(Http2Context.class));
        }

        private DefaultHttpHeaders partial(long stream) throws Throwable {
            DefaultHttpHeaders headers = new DefaultHttpHeaders();
            headers.streamId(stream);
            headers.setHeader("X-Test", "value");
            this.src.offerMessage(new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/").streamId(stream));
            this.src.offerMessage(headers);
            this.handler.onMessage(this.context, this.src, this.dst);
            return headers;
        }

        private void event(AbstractHttp2Event event) throws Throwable {
            try {
                assertTrue(this.handler.onEvent(this.context, SoEventObject.of(this.pipe.channel(), event.getClass(), event)));
            } finally {
                event.release();
            }
        }

        @Override
        public void close() {
            this.pipe.channel().closeNow();
            this.src.clearAndRelease();
            this.dst.clearAndRelease();
            free(drainQueue(this.pipe.channelOutbound()));
        }
    }
}
