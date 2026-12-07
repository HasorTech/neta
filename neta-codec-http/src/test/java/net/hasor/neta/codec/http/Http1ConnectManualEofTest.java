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
public class Http1ConnectManualEofTest extends Http1ConnectManualModeTestSupport {
    public Http1ConnectManualEofTest(boolean oneSlot, boolean separate) {
        super(oneSlot, separate);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void incompleteConnectResponsesFailAtEveryEofBoundary() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean close : new boolean[] { false, true }) {
                for (String complete : new String[] { "HTTP/1.1 200 Connected\r\nX-Held: value\r\n\r\n", "HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 6\r\n\r\ndenied" }) {
                    for (int end = 0; end < complete.length(); end++) {
                        try (Harness h = new Harness(manager, true)) {
                            h.connect(close ? "close" : null);
                            ByteBuf input = ascii(complete.substring(0, end));
                            h.pipe.channel().receiveData(input);
                            h.pipe.channel().notifyInputClosed();
                            h.pipe.channel().close().get(5, TimeUnit.SECONDS);

                            assertTrue(h.pipe.channelInbound().isEmpty(), "incomplete response published at end=" + end);
                            assertFalse(h.pipe.channelInboundErrors().isEmpty(), "missing EOF error at end=" + end);
                            assertTrue(h.pipe.channelInboundErrors().stream().anyMatch(error -> error instanceof HttpProtocolException), h.pipe.channelInboundErrors().toString());
                            assertFalse(h.state().isTransparentMode());
                            if (end > 0) {
                                assertEquals(0, input.refCnt(), "retained prefix at end=" + end);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completedConnectAndOpaqueInputSurviveImmediateEof() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean close : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager, true)) {
                    h.connect(close ? "close" : null);
                    ByteBuf input = ascii("HTTP/1.1 200 Connected\r\n\r\nopaque");
                    h.pipe.channel().receiveData(input);
                    h.pipe.channel().notifyInputClosed();
                    h.pipe.channel().close().get(5, TimeUnit.SECONDS);
                    java.util.List<HttpObject> received = drainQueue(h.pipe.channelInbound());
                    try {
                        assertEquals(2, received.size());
                        FullHttpResponse response = (FullHttpResponse) received.get(0);
                        assertEquals(200, response.status().code());
                        assertFalse(response.isBad());
                        assertEquals(0, response.content().readableBytes());
                        assertInstanceOf(HttpByteBuf.class, received.get(1));
                        assertEquals("opaque", ((HttpByteBuf) received.get(1)).content().getString(0, 6, StandardCharsets.US_ASCII));
                        assertTrue(h.pipe.channelInboundErrors().isEmpty(), h.pipe.channelInboundErrors().toString());
                    } finally {
                        free(received);
                    }

                    assertEquals(0, input.refCnt());
                }
            }
        });
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeDelimitedConnectDenialCompletesOnlyAtEof() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean close : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager, true)) {
                    h.connect(close ? "close" : null);
                    ByteBuf input = ascii("HTTP/1.1 407 Proxy Authentication Required\r\nConnection: close\r\n\r\ndenied");
                    h.pipe.channel().receiveData(input);
                    assertTrue(h.pipe.channelInbound().isEmpty());
                    h.pipe.channel().notifyInputClosed();
                    h.pipe.channel().close().get(5, TimeUnit.SECONDS);
                    java.util.List<HttpObject> received = drainQueue(h.pipe.channelInbound());
                    try {
                        assertEquals(1, received.size());
                        FullHttpResponse response = (FullHttpResponse) received.get(0);
                        assertEquals(407, response.status().code());
                        assertFalse(response.isBad());
                        assertEquals("denied", response.content().getString(0, 6, StandardCharsets.US_ASCII));
                        assertFalse(h.state().isTransparentMode());
                        assertTrue(h.pipe.channelInboundErrors().isEmpty(), h.pipe.channelInboundErrors().toString());
                    } finally {
                        free(received);
                    }

                    assertEquals(0, input.refCnt());
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void permittedSwitchDoesNotRequireOpaqueInputBeforeCleanEof() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean outbound : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager, true)) {
                    h.connect("close");
                    ByteBuf input = ascii("HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 6\r\n\r\nden");
                    h.pipe.channel().receiveData(input);
                    h.publicMode(true, outbound);
                    h.pipe.channel().notifyInputClosed();
                    h.pipe.channel().close().get(5, TimeUnit.SECONDS);

                    assertTrue(h.pipe.channelInbound().isEmpty());
                    assertEquals(0, input.refCnt());
                    assertTrue(h.pipe.channelInboundErrors().isEmpty(), h.pipe.channelInboundErrors().toString());
                    assertTrue(h.pipe.channelOutboundErrors().isEmpty(), h.pipe.channelOutboundErrors().toString());
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void permittedSwitchWithUnconsumedDecodedPartsAcceptsCleanEof() throws Throwable {
        this.verifyQueuedPartialSwitch(true);
    }
}
