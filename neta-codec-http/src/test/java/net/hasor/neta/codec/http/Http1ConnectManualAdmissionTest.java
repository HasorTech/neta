/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.SoEventObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0},separate={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1ConnectManualAdmissionTest extends Http1ConnectManualModeTestSupport {
    public Http1ConnectManualAdmissionTest(boolean oneSlot, boolean separate) {
        super(oneSlot, separate);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void eitherToggleRequiresConfirmationWithoutAnExplicitCloseOption() throws Throwable {
        autoCloseNeta(manager -> {
            for (String prefix : new String[] { "", "HTTP/1.1 100 Continue\r\n\r\n", "HTTP/1.1 200 Connected\r\nX-Held: value\r\n" }) {
                try (Harness h = new Harness(manager)) {
                    h.connect(null);
                    if (StringUtils.isNotEmpty(prefix)) {
                        h.receive(prefix);
                    }
                    h.rejectReset();
                    h.receive(prefix.contains("200") ? "\r\n" : "HTTP/1.1 200 Connected\r\n\r\n");
                    h.mode(true);
                    h.raw();
                }
            }
        });
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitClosePreservesManualOptimisticControl() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                assertTrue(h.connect("keep-alive, cLoSe").contains("connection: keep-alive, cLoSe\r\n"));
                assertThrows(HttpProtocolStateException.class, () -> h.mode(false));

                h.mode(true);
                h.raw();

                assertTrue(h.state().isTransparentMode());
                assertEquals(7, h.state().transparentStreamId());
                assertFalse(h.pipe.channel().isClose());
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void incompleteHeadersCannotBeDiscardedEvenWithClose() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean close : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager)) {
                    h.send(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.CONNECT, "target.example:443"));
                    h.rejectReset();
                    DefaultHttpHeaders headers = new DefaultHttpHeaders();
                    headers.addHeader("host", "target.example:443");
                    if (close) {
                        headers.addHeader("connection", "close");
                    }
                    h.send(headers);
                    h.rejectReset();
                    h.send(new DefaultLastHttpHeaders());
                    if (!close) {
                        h.send(new DefaultLastHttpContent(ByteBuf.EMPTY));
                        h.rejectReset();
                        h.receive("HTTP/1.1 200 Connected\r\n\r\n");
                    }
                    h.mode(true);
                    h.raw();
                }
            }
        });
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectCannotEncodeHttpContent() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean chunked : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager)) {
                    h.send(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.CONNECT, "target.example:443"));
                    DefaultLastHttpHeaders headers = connectHeaders(null);
                    headers.addHeader(chunked ? "transfer-encoding" : "content-length", chunked ? "chunked" : "3");
                    ExecutionException failure = assertThrows(ExecutionException.class, () -> h.pipe.channel().sendData(headers).get(5, TimeUnit.SECONDS));
                    assertInstanceOf(HttpProtocolStateException.class, failure.getCause(), failure.toString());

                    h.pipe.channel().close().get(5, TimeUnit.SECONDS);
                }
            }
        });
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void manualAdmissionUsesSentHeadersNotLaterMutations() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean close : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager)) {
                    h.send(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.CONNECT, "target.example:443"));
                    byte[] field = ("connection: " + (close ? "close" : "other")).getBytes(StandardCharsets.US_ASCII);
                    ByteBuf source = ByteBuf.wrap(field);

                    try {
                        DefaultLastHttpHeaders headers = connectHeaders(null);
                        headers.addHeader("content-length", "0");
                        headers.addDecodedHeader(source, 0, 10, 12, 5);
                        String sent = h.send(headers);
                        h.send(new DefaultLastHttpContent(ByteBuf.EMPTY));
                        assertEquals(close, sent.contains("connection: close\r\n"));
                        System.arraycopy((close ? "other" : "close").getBytes(StandardCharsets.US_ASCII), 0, field, 12, 5);
                        if (!close) {
                            h.rejectReset();
                            h.receive("HTTP/1.1 200 Connected\r\n\r\n");
                        }
                        h.mode(true);
                        h.raw();
                    } finally {
                        source.release();
                    }
                }
            }
        });
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void disablingPendingConnectCannotDiscardAnAggregatedResponse() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager, true)) {
                h.connect("close");
                h.receive("HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 6\r\n\r\nden");
                SoEvent event = SoEventObject.of(h.pipe.channel(), HttpThroughEvent.class, new HttpThroughEvent(false));
                assertThrows(HttpProtocolStateException.class, () -> h.aggregator.onEvent(h.context, event));

                java.util.List<HttpObject> received = receiveAndIntBound(h.pipe, ascii("ied"));
                try {
                    assertEquals(1, received.size());
                    assertInstanceOf(FullHttpResponse.class, received.get(0));
                    FullHttpResponse response = (FullHttpResponse) received.get(0);
                    assertEquals(407, response.status().code());
                    assertEquals("denied", response.content().getString(0, 6, StandardCharsets.US_ASCII));
                } finally {
                    free(received);
                }
            }
        });
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void disablingPendingCloseDoesNotPermitAnotherHttpRequest() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.connect("close");
                assertThrows(HttpProtocolStateException.class, () -> h.mode(false));

                FullHttpRequest next = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/next", ByteBuf.EMPTY);
                next.addHeader("host", "target.example");
                ExecutionException failure = assertThrows(ExecutionException.class, () -> h.pipe.channel().sendData(next).get(5, TimeUnit.SECONDS));
                assertInstanceOf(HttpProtocolStateException.class, failure.getCause(), failure.toString());

                h.pipe.channel().close().get(5, TimeUnit.SECONDS);
                assertTrue(h.pipe.channelOutbound().isEmpty());
            }
        });
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedConnectDoesNotBecomePermissionToForward() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.connect(null);
                h.receive("HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\nContent-Length: 0\r\n\r\n");
                h.rejectReset();
                h.connect("close");
                h.mode(true);
                h.raw();
            }
        });
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void retriedConnectUsesTheNewRequestsCloseOption() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.connect(null);
                h.receive("HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n");
                h.rejectReset();

                // A retry may be built from text instead of the predefined method constant.
                HttpMethod method = new HttpMethod("CONNECT");
                h.send(new DefaultHttpRequest(HttpVersion.HTTP_1_1, method, "target.example:443"));
                h.rejectReset();
                h.send(connectHeaders("close"));
                h.mode(true);
                h.raw();
            }
        });
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void equivalentHttp11ConnectStillRequiresConfirmation() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                HttpVersion version = new HttpVersion("HTTP", 1, 1, true);
                h.send(new DefaultHttpRequest(version, new HttpMethod("CONNECT"), "target.example:443"));
                h.send(connectHeaders(null));
                h.rejectReset();

                h.receive("HTTP/1.1 200 Connected\r\n\r\n");
                h.mode(true);
                h.raw();
            }
        });
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aDifferentRequestsCloseOptionDoesNotAuthorizeConnectPayload() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.connect(null);
                FullHttpRequest next = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/next", ByteBuf.EMPTY);
                next.addHeader("host", "target.example");
                next.addHeader("connection", "close");
                h.send(next);
                h.rejectReset();
            }
        });
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidObjectInTransparentModeDoesNotHoldCloseOpen() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.connect("close");
                h.mode(true);
                ByteBuf bytes = ascii("invalid-content-object");
                ExecutionException failure = assertThrows(ExecutionException.class, () -> h.pipe.channel().sendData(new DefaultHttpContent(bytes)).get(5, TimeUnit.SECONDS));
                assertInstanceOf(HttpProtocolStateException.class, failure.getCause(), failure.toString());

                h.pipe.channel().close().get(5, TimeUnit.SECONDS);

                assertEquals(0, bytes.refCnt());
                assertTrue(h.pipe.channelOutbound().isEmpty());
            }
        });
    }

    private static DefaultLastHttpHeaders connectHeaders(String close) {
        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
        headers.addHeader("host", "target.example:443");
        if (close != null) {
            headers.addHeader("connection", close);
        }
        return headers;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void publicRejectedTogglePreservesTheSplitResponse() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean outbound : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager, true)) {
                    h.connect("close");
                    h.receive("HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 6\r\n\r\nden");
                    h.publicMode(false, outbound);

                    h.assertRejectedEvent(outbound);
                    assertFalse(h.pipe.channel().isClose(), "rejected control must not close the connection");
                    assertFalse(h.state().isTransparentMode());

                    java.util.List<HttpObject> received = receiveAndIntBound(h.pipe, ascii("ied"));
                    try {
                        assertEquals(1, received.size(), "split response was lost");
                        FullHttpResponse response = (FullHttpResponse) received.get(0);
                        assertFalse(response.isBad());
                        assertEquals(407, response.status().code());
                        assertEquals("denied", response.content().getString(0, 6, StandardCharsets.US_ASCII));
                    } finally {
                        free(received);
                    }

                    assertTrue(h.pipe.channelInboundErrors().isEmpty(), h.pipe.channelInboundErrors().toString());
                    assertTrue(h.pipe.channelOutboundErrors().isEmpty(), h.pipe.channelOutboundErrors().toString());
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void publicEarlyToggleCannotEraseIncompleteSuccessHeaders() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean outbound : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager, true)) {
                    h.connect(null);
                    h.receive("HTTP/1.1 200 Connected\r\nX-Held: value\r\n");
                    h.publicMode(true, outbound);

                    h.assertRejectedEvent(outbound);
                    assertFalse(h.state().isTransparentMode());

                    java.util.List<HttpObject> received = receiveAndIntBound(h.pipe, ascii("\r\n"));
                    try {
                        assertEquals(1, received.size());
                        FullHttpResponse response = (FullHttpResponse) received.get(0);
                        assertFalse(response.isBad());
                        assertEquals(200, response.status().code());
                        assertEquals("value", response.getString("x-held"));
                    } finally {
                        free(received);
                    }

                    h.raw();

                    assertTrue(h.pipe.channelInboundErrors().isEmpty(), h.pipe.channelInboundErrors().toString());
                    assertTrue(h.pipe.channelOutboundErrors().isEmpty(), h.pipe.channelOutboundErrors().toString());
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void publicControlPreservesConfirmedAndExplicitCloseTunnels() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean outbound : new boolean[] { false, true }) {
                for (boolean early : new boolean[] { false, true }) {
                    try (Harness h = new Harness(manager, true)) {
                        h.connect(early ? "close" : null);
                        if (!early) {
                            h.receive("HTTP/1.1 200 Connected\r\n\r\n");
                        }
                        h.publicMode(true, outbound);
                        h.raw();
                        java.util.List<HttpObject> received = receiveAndIntBound(h.pipe, ascii("opaque"));
                        try {
                            assertEquals(1, received.size());
                            assertInstanceOf(HttpByteBuf.class, received.get(0));
                            assertEquals(7, received.get(0).streamId());
                            assertEquals("opaque", ((HttpByteBuf) received.get(0)).content().getString(0, 6, StandardCharsets.US_ASCII));
                        } finally {
                            free(received);
                        }

                        assertTrue(h.pipe.channelInboundErrors().isEmpty(), h.pipe.channelInboundErrors().toString());
                        assertTrue(h.pipe.channelOutboundErrors().isEmpty(), h.pipe.channelOutboundErrors().toString());
                    }
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void directContextControlRetainsBothRfcCompatibleChoices() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean early : new boolean[] { false, true }) {
                for (boolean explicitStream : new boolean[] { false, true }) {
                    try (Harness h = new Harness(manager)) {
                        h.connect(early ? "close" : null);
                        if (!early) {
                            h.receive("HTTP/1.1 200 Connected\r\n\r\n");
                        }
                        boolean changed = explicitStream ? h.state().switchTransparentMode(true, 7) : h.state().switchTransparentMode(true);
                        assertEquals(early, changed, "confirmed CONNECT is already transparent");
                        assertEquals(explicitStream ? 7 : 0, h.state().transparentStreamId());
                        h.raw();
                        java.util.List<HttpObject> received = receiveAndIntBound(h.pipe, ascii("opaque"));
                        try {
                            assertEquals(1, received.size());
                            assertInstanceOf(HttpByteBuf.class, received.get(0));
                            assertEquals(explicitStream ? 7 : 0, received.get(0).streamId());
                            assertEquals("opaque", ((HttpByteBuf) received.get(0)).content().getString(0, 6, StandardCharsets.US_ASCII));
                        } finally {
                            free(received);
                        }

                        assertTrue(h.pipe.channelInboundErrors().isEmpty(), h.pipe.channelInboundErrors().toString());
                        assertTrue(h.pipe.channelOutboundErrors().isEmpty(), h.pipe.channelOutboundErrors().toString());
                    }
                }
            }
        });
    }
}
