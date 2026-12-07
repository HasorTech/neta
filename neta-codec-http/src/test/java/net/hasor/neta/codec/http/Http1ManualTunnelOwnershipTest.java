/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0},separate={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1ManualTunnelOwnershipTest extends Http1ConnectManualModeTestSupport {
    public Http1ManualTunnelOwnershipTest(boolean oneSlot, boolean separate) {
        super(oneSlot, separate);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void genericManualControlStillWorksWithoutConnect() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.mode(true);
                h.raw();
                h.mode(false);
                assertFalse(h.state().isTransparentMode());
                h.connect(null);
                h.receive("HTTP/1.1 204 Connected\r\n\r\n");
                h.raw();
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void permittedPublicSwitchDiscardsPartialAggregationButPreservesFollowingBytes() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean outbound : new boolean[] { false, true }) {
                for (String prefix : new String[] { "H", "HTTP/1.1 200 Connected\r\nX-Held: val", "HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 6\r\n\r\nden" }) {
                    try (Harness h = new Harness(manager, true)) {
                        h.connect("close");
                        ByteBuf input = ascii(prefix);
                        h.pipe.channel().receiveData(input);
                        assertTrue(h.pipe.channelInbound().isEmpty(), "incomplete response published");
                        h.publicMode(true, outbound);
                        assertTrue(h.state().isTransparentMode());

                        java.util.List<HttpObject> received = receiveAndIntBound(h.pipe, ascii("opaque"));
                        try {
                            assertEquals(1, received.size(), "lost opaque input: outbound=" + outbound + ", prefix=" + prefix);
                            assertInstanceOf(HttpByteBuf.class, received.get(0), received.get(0).getClass().toString());
                            assertEquals(7, received.get(0).streamId());
                            assertEquals("opaque", ((HttpByteBuf) received.get(0)).content().getString(0, 6, StandardCharsets.US_ASCII));
                        } finally {
                            free(received);
                        }

                        assertEquals(0, input.refCnt(), "partial input retained after handoff");
                        h.raw();

                        assertTrue(h.pipe.channelInboundErrors().isEmpty(), h.pipe.channelInboundErrors().toString());
                        assertTrue(h.pipe.channelOutboundErrors().isEmpty(), h.pipe.channelOutboundErrors().toString());
                    }
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void permittedSwitchDoesNotReleasePreviouslyPublishedParts() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean outbound : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager)) {
                    h.connect("close");
                    ByteBuf input = ascii("HTTP/1.1 407 Proxy Authentication Required\r\nX-Held: value\r\nContent-Length: 6\r\n\r\nden");
                    java.util.List<HttpObject> published = receiveAndIntBound(h.pipe, input);

                    try {
                        HttpResponse response = (HttpResponse) published.stream().filter(p -> p instanceof HttpResponse).findFirst().get();
                        HttpHeaders headers = (HttpHeaders) published.stream().filter(p -> p instanceof HttpHeaders).findFirst().get();
                        HttpContent content = (HttpContent) published.stream().filter(p -> p instanceof HttpContent).findFirst().get();
                        int references = content.content().refCnt();
                        h.publicMode(true, outbound);

                        assertEquals(407, response.status().code());
                        assertEquals("value", headers.getString("x-held"));
                        assertEquals("den", content.content().getString(0, 3, StandardCharsets.US_ASCII));
                        assertEquals(references, content.content().refCnt());
                        h.raw();
                    } finally {
                        free(published);
                    }

                    assertEquals(0, input.refCnt());
                    assertTrue(h.pipe.channelInboundErrors().isEmpty(), h.pipe.channelInboundErrors().toString());
                    assertTrue(h.pipe.channelOutboundErrors().isEmpty(), h.pipe.channelOutboundErrors().toString());
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void permittedSwitchPreservesBlockedOpaqueInputAndForcedCloseOwnership() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean outbound : new boolean[] { false, true }) {
                for (boolean forceClose : new boolean[] { false, true }) {
                    try (Harness h = new Harness(manager, true)) {
                        h.connect("close");
                        h.blocked = true;
                        int capacity = h.capacity;
                        for (int i = 0; i < capacity; i++)
                            h.receive("HTTP/1.1 100 Continue\r\n\r\n");
                        ByteBuf partial = ascii("HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 6\r\n\r\nden");
                        h.pipe.channel().receiveData(partial);
                        h.publicMode(true, outbound);
                        ByteBuf opaque = ascii("opaque");
                        h.pipe.channel().receiveData(opaque);
                        assertTrue(h.pipe.channelInbound().isEmpty());
                        if (forceClose) {
                            h.pipe.channel().closeNow();
                        } else {
                            h.blocked = false;
                            h.pipe.channel().receiveData();
                            java.util.List<HttpObject> received = drainQueue(h.pipe.channelInbound());
                            try {
                                assertEquals(capacity + 1, received.size());
                                for (int i = 0; i < capacity; i++) {
                                    assertInstanceOf(FullHttpResponse.class, received.get(i));
                                    assertEquals(100, ((FullHttpResponse) received.get(i)).status().code());
                                }
                                HttpObject last = received.get(capacity);
                                assertInstanceOf(HttpByteBuf.class, last);
                                assertEquals(7, last.streamId());
                                assertEquals("opaque", ((HttpByteBuf) last).content().getString(0, 6, StandardCharsets.US_ASCII));
                            } finally {
                                free(received);
                            }
                        }

                        assertEquals(0, partial.refCnt());
                        assertEquals(0, opaque.refCnt());
                        assertTrue(h.pipe.channelInboundErrors().isEmpty(), h.pipe.channelInboundErrors().toString());
                        assertTrue(h.pipe.channelOutboundErrors().isEmpty(), h.pipe.channelOutboundErrors().toString());
                    }
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void permittedSwitchWithUnconsumedDecodedPartsPreservesOpaqueInput() throws Throwable {
        this.verifyQueuedPartialSwitch(false);
    }
}
