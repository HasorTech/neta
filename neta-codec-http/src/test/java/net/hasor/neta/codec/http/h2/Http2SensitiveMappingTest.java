/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.ArrayList;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2SensitiveMappingTest extends AbstractHttp2Test {
    @Test
    public void receivedAuthorityAndSchemeKeepSensitivityAfterTranslation() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(true)), VrtSoConfig.asServer());
            HttpHeaders fields = headers(":method", "GET", ":path", "/");
            fields.addHeader(":scheme", "https", true).addHeader(":authority", "example.test", true);
            byte[] block;
            try {
                block = new HpackEncoder(4096).encode(fields);
            } finally {
                fields.release();
            }
            List<HttpObject> received = receiveAndIntBound(pipe, Http2Frame.headers(1, 5, block));
            try {
                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                HttpHeaders headers = (HttpHeaders) received.stream().filter(value -> value instanceof HttpHeaders).findFirst().orElseThrow();
                assertEquals(List.of(true), sensitivity(headers, "host"));
                HttpRequest request = (HttpRequest) received.stream().filter(value -> value instanceof HttpRequest).findFirst().orElseThrow();
                assertEquals("https", request.scheme());
                assertTrue(request.isSchemeSensitive());
                assertFalse(headers.containsHeader("x-forwarded-proto"));
            } finally {
                free(received);
                free(receiveAndOutBound(pipe));
            }
        });
    }

    @Test
    public void outgoingHostAndSchemeKeepSensitivityAfterTranslation() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(false)), VrtSoConfig.asClient());
            FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/");
            request.addHeader("host", "example.test", true);
            request.scheme("HTTPS", true);
            request.addHeader(":scheme", "https");
            List<Http2Frame> sent = sendAndOutBound(pipe, request);
            try {
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                Http2Frame frame = sent.stream().filter(value -> value.type() == Http2FrameType.HEADERS).findFirst().orElseThrow();
                HttpHeaders headers = new HpackDecoder(4096, 8192).decode(frame.payload(), frame.payloadOffset(), frame.payloadLength());

                try {
                    assertEquals(List.of(true), sensitivity(headers, ":authority"));
                    assertEquals(List.of(true), sensitivity(headers, ":scheme"));
                    assertEquals("https", headers.getString(":scheme"));
                } finally {
                    headers.release();
                }
            } finally {
                free(sent);
            }
        });
    }

    private static List<Boolean> sensitivity(HttpHeaders fields, String expected) {
        List<Boolean> flags = new ArrayList<>();
        fields.forEachHeader((name, value, sensitive) -> {
            if (StringUtils.equalsIgnoreCase(name, expected)) {
                flags.add(sensitive);
            }
        });
        return flags;
    }

    @Test
    public void conflictingOrInvalidSchemesAreRejectedWithoutPoisoningTheConnection() throws Throwable {
        for (boolean staged : new boolean[] { false, true }) {
            for (String scheme : new String[] { "https", "", "1invalid" }) {
                autoCloseNeta(manager -> {
                    VirtualPipe pipe = openVirtualPipe(manager, ctx -> ctx.addLast("h2", new Http2ObjectDuplex(false)), VrtSoConfig.asClient());
                    FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/");
                    request.scheme(scheme, true).streamId(1);
                    request.addHeader("host", "example.test");
                    if (StringUtils.equals(scheme, "https")) {
                        request.addHeader(":scheme", "http");
                    }
                    List<Http2Frame> frames;
                    if (staged) {
                        DefaultHttpRequest line = new DefaultHttpRequest(request);
                        HttpHeaders headers = new DefaultLastHttpHeaders().appendHeaders(request);
                        headers.streamId(1);
                        request.release();
                        frames = sendAndOutBound(pipe, line, headers);
                    } else {
                        frames = sendAndOutBound(pipe, request);
                    }
                    try {
                        assertNotNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                        assertTrue(frames.stream().noneMatch(frame -> frame.streamId() == 1));
                        assertFalse(pipe.channel().isClose());
                    } finally {
                        free(frames);
                    }
                    FullHttpRequest healthy = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/next");
                    healthy.scheme("http").streamId(3);
                    frames = sendAndOutBound(pipe, healthy);
                    try {
                        Http2Frame frame = findFrame(frames, Http2FrameType.HEADERS);
                        assertNotNull(frame);
                        assertEquals(3, frame.streamId());
                    } finally {
                        free(frames);
                        pipe.channel().closeNow();
                    }
                });
            }
        }
    }
}
