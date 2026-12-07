/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class Http1UpgradeBackpressureTest extends AbstractHttpTest {
    private static final String REQUEST  = "GET /upgrade HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: echo/1\r\n\r\n";
    private static final String RESPONSE = "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: echo/1\r\n\r\n";

    @Test
    public void blocked101PreservesAllEncodedBytesAcrossAnExplicitModeEvent() throws Throwable {
        autoCloseNeta(neta -> {
            long allocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            try (Harness h = new Harness(neta, true)) {
                free(h.decode(REQUEST));
                ByteBuf first = ascii("first");
                ByteBuf second = ascii("second");
                assertTrue(h.sent.offerMessage(switching(first)));
                assertTrue(h.sent.offerMessage(DefaultHttpByteBuf.newInstance(second, 0)));
                h.run(false);
                h.assertBlockedOutput();

                h.mode(true);

                assertTrue(h.drain().endsWith("\r\n\r\nfirstsecond"));
                assertEquals(0, first.refCnt());
                assertEquals(0, second.refCnt());
            }

            assertEquals(allocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        });
    }

    @Test
    public void closeReleasesBlockedUpgradeOutputWithoutConsumingUnownedInput() throws Throwable {
        autoCloseNeta(neta -> {
            long allocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            ByteBuf first = ascii("first");
            ByteBuf second = ascii("second");

            try (Harness h = new Harness(neta, true)) {
                free(h.decode(REQUEST));
                h.sent.offerMessage(switching(first));
                h.sent.offerMessage(DefaultHttpByteBuf.newInstance(second, 0));
                h.run(false);
                h.assertBlockedOutput();

                h.pipe.channel().closeNow();

                assertEquals(0, first.refCnt());
                assertEquals(1, second.refCnt());
                assertEquals(1, h.sent.queueSize());
            }

            assertEquals(0, second.refCnt());
            assertEquals(allocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        });
    }

    @Test
    public void clientConfirmationCannotOvertakeAnAlreadyEncodedRequestBody() throws Throwable {
        autoCloseNeta(neta -> {
            long allocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            try (Harness h = new Harness(neta, false)) {
                FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upgrade", ascii("abc"));
                request.appendHeaders(offerHeaders());
                assertTrue(h.sent.offerMessage(request));
                h.run(false);
                free(h.decode(RESPONSE + "ready"));

                assertTrue(h.context.context(HttpContextImpl.class).isRequestTransparent());
                assertTrue(h.sent.offerMessage(DefaultHttpByteBuf.newInstance(ascii("raw"), 0)));
                h.assertBlockedOutput();

                h.mode(true);
                assertTrue(h.drain().endsWith("\r\n\r\nabcraw"));
            }

            assertEquals(allocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
        });
    }

    @Test
    public void explicitModeCannotDiscardAnUnfinishedRequestAfterEarly101() throws Throwable {
        autoCloseNeta(neta -> {
            for (boolean server : new boolean[] { false, true }) {
                for (boolean enabled : new boolean[] { false, true }) {
                    try (Harness h = new Harness(neta, server)) {
                        if (server) {
                            free(h.decode(REQUEST.replace("GET", "POST").replace("\r\n\r\n", "\r\nContent-Length: 3\r\n\r\n")));
                            h.sent.offerMessage(switching(ByteBuf.EMPTY));
                            h.drain();
                        } else {
                            h.sent.offerMessage(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upgrade"));
                            h.sent.offerMessage(offerHeaders());
                            h.drain();
                            free(h.decode(RESPONSE));
                        }
                        HttpContextImpl state = h.context.context(HttpContextImpl.class);
                        assertTrue(state.isTransparentMode());
                        assertFalse(state.isRequestTransparent());
                        assertThrows(HttpProtocolStateException.class, () -> h.mode(enabled));
                        assertFalse(state.isRequestTransparent());
                        if (server) {
                            List<HttpObject> received = h.decode("abcraw");
                            try {
                                assertEquals(2, received.size());
                                assertEquals("abc", ((HttpContent) received.get(0)).content().getString(0, 3, StandardCharsets.US_ASCII));
                                assertEquals("raw", ((HttpByteBuf) received.get(1)).content().getString(0, 3, StandardCharsets.US_ASCII));
                            } finally {
                                free(received);
                            }
                        } else {
                            h.sent.offerMessage(new DefaultLastHttpContent(ascii("abc")));
                            h.sent.offerMessage(DefaultHttpByteBuf.newInstance(ascii("raw"), 0));
                            assertEquals("abcraw", h.drain());
                        }
                        assertTrue(state.isRequestTransparent());
                    }
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void publicRejectedModeEventsPreserveTheUnfinishedUpgradeBody() throws Throwable {
        autoCloseNeta(neta -> {
            for (boolean server : new boolean[] { false, true }) {
                for (boolean outbound : new boolean[] { false, true }) {
                    try (Harness h = new Harness(neta, server)) {
                        if (server) {
                            free(h.decode(REQUEST.replace("GET", "POST").replace("\r\n\r\n", "\r\nContent-Length: 3\r\n\r\n")));
                            h.sent.offerMessage(switching(ByteBuf.EMPTY));
                            h.drain();
                        } else {
                            h.sent.offerMessage(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upgrade"));
                            h.sent.offerMessage(offerHeaders());
                            h.drain();
                            free(h.decode(RESPONSE));
                        }
                        HttpContextImpl state = h.context.context(HttpContextImpl.class);
                        for (boolean enabled : new boolean[] { false, true }) {
                            HttpThroughEvent event = new HttpThroughEvent(enabled);
                            if (outbound) {
                                h.context.fireEventSnd(HttpThroughEvent.class, event);
                            } else {
                                h.pipe.channel().fireEvent(HttpThroughEvent.class, event);
                            }
                            List<Throwable> errors = drainQueue(outbound ? h.pipe.channelOutboundErrors() : h.pipe.channelInboundErrors());
                            assertEquals(1, errors.size(), errors.toString());
                            Throwable reason = errors.get(0);
                            while (reason.getCause() != null)
                                reason = reason.getCause();

                            assertInstanceOf(HttpProtocolStateException.class, reason, reason.toString());
                            assertTrue(state.isTransparentMode());
                            assertFalse(state.isRequestTransparent());
                            assertFalse(h.pipe.channel().isClose());
                        }
                        if (server) {
                            List<HttpObject> received = h.decode("abcraw");
                            try {
                                assertEquals(2, received.size());
                                assertEquals("abc", ((HttpContent) received.get(0)).content().getString(0, 3, StandardCharsets.US_ASCII));
                                assertEquals("raw", ((HttpByteBuf) received.get(1)).content().getString(0, 3, StandardCharsets.US_ASCII));
                            } finally {
                                free(received);
                            }
                        } else {
                            h.sent.offerMessage(new DefaultLastHttpContent(ascii("abc")));
                            h.sent.offerMessage(DefaultHttpByteBuf.newInstance(ascii("raw"), 0));
                            assertEquals("abcraw", h.drain());
                        }

                        assertTrue(state.isRequestTransparent());
                        assertTrue(h.pipe.channelInboundErrors().isEmpty(), h.pipe.channelInboundErrors().toString());
                        assertTrue(h.pipe.channelOutboundErrors().isEmpty(), h.pipe.channelOutboundErrors().toString());
                    }
                }
            }
        });
    }

    @Test
    public void blockedReceiveKeepsCoalescedRawBytesUntilDrainedOrClosed() throws Throwable {
        autoCloseNeta(neta -> {
            for (boolean close : new boolean[] { false, true }) {
                long allocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
                ByteBuf wire = ascii(RESPONSE + "raw");

                try (Harness h = new Harness(neta, false)) {
                    FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upgrade", ascii("abc"));
                    request.appendHeaders(offerHeaders());
                    h.sent.offerMessage(request);
                    h.drain();
                    h.input.offerMessage(wire);
                    h.run(true);
                    HttpObject first = h.received.peekMessage();
                    assertInstanceOf(HttpResponse.class, first);
                    long blocked = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
                    for (int i = 0; i < 100; i++) {
                        h.run(true);
                        assertSame(first, h.received.peekMessage());
                        assertEquals(blocked, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
                    }
                    if (!close) {
                        List<HttpObject> objects = h.decode(null);
                        try {
                            assertInstanceOf(HttpByteBuf.class, objects.get(objects.size() - 1));
                            assertEquals("raw", ((HttpByteBuf) objects.get(objects.size() - 1)).content().getString(0, 3, StandardCharsets.US_ASCII));
                        } finally {
                            free(objects);
                        }
                    }
                }

                assertEquals(0, wire.refCnt());
                assertEquals(allocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
            }
        });
    }

    @Test
    public void manualConnectTransitionPreservesQueuedRequestBeforeOpaqueBytes() throws Throwable {
        autoCloseNeta(neta -> {
            for (boolean confirmed : new boolean[] { false, true }) {
                long allocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
                try (Harness h = new Harness(neta, false)) {
                    FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.CONNECT, "localhost:443", ByteBuf.EMPTY);
                    request.addHeader("host", "localhost:443");
                    if (!confirmed) {
                        request.addHeader("connection", "close");
                    }
                    assertTrue(h.sent.offerMessage(request));
                    h.run(false);
                    ByteBuf first = h.output.peekMessage();
                    assertNotNull(first);

                    if (confirmed) {
                        free(h.decode("HTTP/1.1 200 Connected\r\n\r\n"));
                    }
                    h.mode(true);
                    ByteBuf raw = ascii("opaque");
                    assertTrue(h.sent.offerMessage(DefaultHttpByteBuf.newInstance(raw, 0)));
                    for (int i = 0; i < 100; i++) {
                        h.run(false);
                        assertSame(first, h.output.peekMessage());
                        assertEquals(1, h.sent.queueSize());
                        assertEquals(1, raw.refCnt());
                    }

                    assertEquals("CONNECT localhost:443 HTTP/1.1\r\nhost: localhost:443\r\n" + (confirmed ? "" : "connection: close\r\n") + "\r\nopaque", h.drain());
                    assertEquals(0, raw.refCnt());
                }

                assertEquals(allocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
            }
        });
    }

    private static FullHttpResponse switching(ByteBuf bytes) {
        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.SWITCHING_PROTOCOLS, bytes);
        response.addHeader(HttpHeaderNames.CONNECTION, "Upgrade");
        response.addHeader(HttpHeaderNames.UPGRADE, "echo/1");
        return response;
    }

    private static LastHttpHeaders offerHeaders() {
        LastHttpHeaders headers = new DefaultLastHttpHeaders();
        headers.addHeader(HttpHeaderNames.HOST, "localhost");
        headers.addHeader(HttpHeaderNames.CONNECTION, "Upgrade");
        headers.addHeader(HttpHeaderNames.UPGRADE, "echo/1");
        headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, "3");
        return headers;
    }

    private final class Harness implements AutoCloseable {
        private final ProtoQueue<ByteBuf>                                   input    = new ProtoQueue<>(1);
        private final ProtoQueue<HttpObject>                                received = new ProtoQueue<>(1);
        private final ProtoQueue<HttpObject>                                sent     = new ProtoQueue<>(2);
        private final ProtoQueue<ByteBuf>                                   output   = new ProtoQueue<>(1);
        private final ProtoDuplex<ByteBuf, HttpObject, HttpObject, ByteBuf> codec;
        private final VirtualPipe                                           pipe;
        private       ProtoContext                                          context;

        private Harness(NetManager neta, boolean server) throws Throwable {
            this.codec = server ? new HttpServerDuplex() {
                @Override
                public void onInit(String name, int receive, int send, ProtoContext context) throws Throwable {
                    super.onInit(name, receive, send, context);
                    Harness.this.context = context;
                }
            } : new HttpClientDuplex() {
                @Override
                public void onInit(String name, int receive, int send, ProtoContext context) throws Throwable {
                    super.onInit(name, receive, send, context);
                    Harness.this.context = context;
                }
            };
            this.pipe = openVirtualPipe(neta, ctx -> ctx.addLast("http", this.codec), server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            assertNotNull(this.context);
        }

        private void run(boolean receive) throws Throwable {
            assertEquals(ProtoStatus.Next, this.codec.onMessage(this.context, receive, this.input, this.received, this.sent, this.output));
        }

        private void mode(boolean enabled) throws Throwable {
            this.codec.onEvent(this.context, SoEventObject.of(this.pipe.channel(), HttpThroughEvent.class, new HttpThroughEvent(enabled)), true);
        }

        private void assertBlockedOutput() throws Throwable {
            ByteBuf first = this.output.peekMessage();
            assertNotNull(first);
            long allocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            for (int i = 0; i < 100; i++) {
                this.run(false);
                assertSame(first, this.output.peekMessage());
                assertFalse(this.sent.hasSlot());
                assertEquals(allocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
            }
        }

        private String drain() throws Throwable {
            StringBuilder bytes = new StringBuilder();
            for (int i = 0; i < 32; i++) {
                this.run(false);
                ByteBuf part = this.output.takeMessage();
                if (part != null) {
                    try {
                        bytes.append(part.getString(0, part.readableBytes(), StandardCharsets.US_ASCII));
                    } finally {
                        part.release();
                    }
                }
                if (this.sent.slotSize() == this.sent.getCapacity()) {
                    return bytes.toString();
                }
            }
            throw new AssertionError("upgrade output did not drain");
        }

        private List<HttpObject> decode(String bytes) throws Throwable {
            List<HttpObject> objects = new ArrayList<>();
            if (bytes != null) {
                assertTrue(this.input.offerMessage(ascii(bytes)));
            }
            for (int i = 0; i < 32; i++) {
                this.run(true);
                HttpObject object = this.received.takeMessage();
                if (object == null) {
                    return objects;
                }

                objects.add(object);
            }
            free(objects);
            throw new AssertionError("upgrade input did not drain");
        }

        @Override
        public void close() {
            this.pipe.channel().closeNow();
            this.input.clearAndRelease();
            this.received.clearAndRelease();
            this.sent.clearAndRelease();
            this.output.clearAndRelease();
        }
    }
}
