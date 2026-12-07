/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.upgrade;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1UpgradeHandshakeTest extends Http1UpgradeConformanceTestSupport {
    public Http1UpgradeHandshakeTest(boolean oneSlot) {
        super(oneSlot);
    }

    private static final String RAW = "HTTP/1.1 599 opaque\r\n\r\n\u0000\u00ff";

    @Test
    public void clientTransfersCoalescedUpgradeBytesAcrossEverySplit() throws Throwable {
        byte[] wire = (SWITCH + RAW).getBytes(StandardCharsets.ISO_8859_1);
        autoCloseNeta(neta -> {
            for (int split = 0; split <= wire.length; split++) {
                VirtualPipe pipe = client(neta);
                List<HttpObject> received = new ArrayList<>();

                try {
                    free(sendAndOutBound(pipe, offer(HttpVersion.HTTP_1_1)));
                    received.addAll(receiveAndIntBound(pipe, ByteBuf.wrap(Arrays.copyOfRange(wire, 0, split))));
                    received.addAll(receiveAndIntBound(pipe, ByteBuf.wrap(Arrays.copyOfRange(wire, split, wire.length))));

                    assertTrue(pipe.channelInboundErrors().isEmpty(), "split=" + split + " " + pipe.channelInboundErrors());
                    assertResponseAndRaw(received, 0, RAW);
                    assertEquals("outbound", text(sendAndOutBound(pipe, DefaultHttpByteBuf.newInstance(ascii("outbound"), 0))));
                } finally {
                    free(received);
                    pipe.channel().closeNow();
                }
            }
        });
    }

    @Test
    public void clientRejectsMissingMalformedOrUnsolicitedSelection() throws Throwable {
        for (String fields : new String[] { "Connection: upgrade\r\n", "Upgrade: echo/1\r\n", "Connection: xupgrade\r\nUpgrade: echo/1\r\n", "Connection: upgrade\r\nUpgrade: other/1\r\n", "Connection: upgrade\r\nUpgrade: echo/2\r\n", "Connection: upgrade\r\nUpgrade: echo/\r\n", "Connection: upgrade\r\nUpgrade: echo/1; x=y\r\n", "Connection: upgrade\r\nUpgrade: \r\n" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = client(neta);
                try {
                    free(sendAndOutBound(pipe, offer(HttpVersion.HTTP_1_1)));
                    free(receiveAndIntBound(pipe, ascii("HTTP/1.1 101 Switching Protocols\r\n" + fields + "\r\nopaque")));

                    assertFalse(pipe.channelInboundErrors().isEmpty(), "accepted invalid 101: " + fields);
                    assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));
                } finally {
                    pipe.channel().closeNow();
                }
            });
        }
    }

    @Test
    public void clientRejects101WithoutAnOfferedUpgrade() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = client(neta);
            try {
                FullHttpRequest request = offer(HttpVersion.HTTP_1_1);
                request.removeHeader(HttpHeaderNames.UPGRADE);
                free(sendAndOutBound(pipe, request));
                free(receiveAndIntBound(pipe, ascii(SWITCH)));
                assertFalse(pipe.channelInboundErrors().isEmpty());
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void clientRejectsHttp10SwitchingResponse() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = client(neta);
            try {
                free(sendAndOutBound(pipe, offer(HttpVersion.HTTP_1_1)));
                free(receiveAndIntBound(pipe, ascii(SWITCH.replace("HTTP/1.1", "HTTP/1.0"))));
                assertFalse(pipe.channelInboundErrors().isEmpty());
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void upgradeOfferIsCorrelatedAfterAnEarlierPipelinedRequest() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = client(neta);
            List<HttpObject> received = null;

            try {
                FullHttpRequest ordinary = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/first");
                ordinary.addHeader(HttpHeaderNames.HOST, "localhost");
                free(sendAndOutBound(pipe, ordinary, offer(HttpVersion.HTTP_1_1)));
                received = receiveAndIntBound(pipe, ByteBuf.wrap(("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n" + SWITCH + RAW).getBytes(StandardCharsets.ISO_8859_1)));

                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertEquals(200, ((FullHttpResponse) received.get(0)).status().code());
                assertResponseAndRaw(received, 1, RAW);
            } finally {
                free(received);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void serverTransfersRawBytesAfter101WithoutAnExplicitThroughEvent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = server(neta);
            try {
                free(receiveAndIntBound(pipe, ascii(requestHead(HttpVersion.HTTP_1_1, false))));
                String wire = text(sendAndOutBound(pipe, switching(), DefaultHttpByteBuf.newInstance(ascii("ready"), 0)));
                assertTrue(wire.startsWith("HTTP/1.1 101 "), wire);
                assertTrue(wire.endsWith("\r\n\r\nready"), wire);
                assertFalse(StringUtils.lowerCase(wire, Locale.ROOT).contains("content-length"), wire);

                List<HttpObject> raw = receiveAndIntBound(pipe, ByteBuf.wrap(RAW.getBytes(StandardCharsets.ISO_8859_1)));
                try {
                    assertRaw(raw, 0, RAW);
                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                } finally {
                    free(raw);
                }
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void serverRejects101ForAnIgnoredHttp10Upgrade() throws Throwable {
        assertServerRejects(requestHead(HttpVersion.HTTP_1_0, false), switching());
    }

    @Test
    public void serverRejectsAnUnofferedProtocolOrMissingSelection() throws Throwable {
        FullHttpResponse unoffered = switching();
        unoffered.setHeader(HttpHeaderNames.UPGRADE, "other/1");
        assertServerRejects(requestHead(HttpVersion.HTTP_1_1, false), unoffered);

        FullHttpResponse missing = switching();
        missing.removeHeader(HttpHeaderNames.UPGRADE);
        assertServerRejects(requestHead(HttpVersion.HTTP_1_1, false), missing);
    }

    @Test
    public void decliningAnUpgradeKeepsHttpFramingAndAllowsNextRequest() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = client(neta);
            try {
                for (int i = 0; i < 2; i++) {
                    free(sendAndOutBound(pipe, offer(HttpVersion.HTTP_1_1)));
                    List<HttpObject> received = receiveAndIntBound(pipe, ascii("HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc"));
                    try {
                        assertEquals(1, received.size());
                        FullHttpResponse response = (FullHttpResponse) received.get(0);
                        assertEquals(200, response.status().code());
                        assertEquals("abc", response.content().getString(0, 3, StandardCharsets.US_ASCII));
                    } finally {
                        free(received);
                    }
                }

                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void clientCombinesUpgradeFieldsAndMatchesNamesWithoutChangingVersionCase() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = client(neta);
            List<HttpObject> received = null;

            try {
                FullHttpRequest request = offer(HttpVersion.HTTP_1_1);
                request.setHeader(HttpHeaderNames.UPGRADE, "Echo/vA");
                request.addHeader(HttpHeaderNames.UPGRADE, "transport/1");
                free(sendAndOutBound(pipe, request));
                received = receiveAndIntBound(pipe, ascii("HTTP/1.1 101 Switching Protocols\r\nConnection: keep-alive\r\nConnection: Upgrade\r\n" + "Upgrade: , TRANSPORT/1,\r\nUpgrade: echo/vA\r\n\r\nraw"));

                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertResponseAndRaw(received, 0, "raw");
            } finally {
                free(received);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void clientRejectsAProtocolVersionWithDifferentCase() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = client(neta);
            try {
                FullHttpRequest request = offer(HttpVersion.HTTP_1_1);
                request.setHeader(HttpHeaderNames.UPGRADE, "echo/vA");
                free(sendAndOutBound(pipe, request));
                free(receiveAndIntBound(pipe, ascii(SWITCH.replace("echo/1", "echo/va"))));
                assertFalse(pipe.channelInboundErrors().isEmpty());
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void declinedOfferDoesNotAuthorizeANewerOrdinaryRequest() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = client(neta);
            try {
                FullHttpRequest ordinary = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/ordinary");
                ordinary.addHeader(HttpHeaderNames.HOST, "localhost");
                free(sendAndOutBound(pipe, offer(HttpVersion.HTTP_1_1), ordinary));
                free(receiveAndIntBound(pipe, ascii("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n" + SWITCH)));
                assertFalse(pipe.channelInboundErrors().isEmpty());
            } finally {
                pipe.channel().closeNow();
            }
        });
    }
}
