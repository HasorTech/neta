/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "staged={0},oneSlot={1},sensitive={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2RequestTargetTranslationTest extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        List<Object[]> values = new ArrayList<>();
        for (boolean staged : new boolean[] { false, true }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (boolean sensitive : new boolean[] { false, true })
                    values.add(new Object[] { staged, oneSlot, sensitive });
            }
        }

        return values;
    }

    private final boolean staged;
    private final boolean oneSlot;
    private final boolean sensitive;

    public Http2RequestTargetTranslationTest(boolean staged, boolean oneSlot, boolean sensitive) {
        this.staged = staged;
        this.oneSlot = oneSlot;
        this.sensitive = sensitive;
    }

    @Test
    public void absoluteHttp1TargetsPreserveComponentsAndSensitivityAfterCopyAndRelease() throws Throwable {
        autoCloseNeta(manager -> {
            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                for (String[] sample : new String[][] { { "GET", "https://actual.test/path?query", "https", "actual.test", "/path?query" }, { "GET", "HtTp://[v1.a:b]:8080/a%2Fb?x=%2F", "http", "[v1.a:b]:8080", "/a%2Fb?x=%2F" }, { "GET", "https://[2001:db8::1]:8443", "https", "[2001:db8::1]:8443", "/" }, { "GET", "http://actual.test?", "http", "actual.test", "/?" }, { "OPTIONS", "http://actual.test", "http", "actual.test", "*" }, { "OPTIONS", "http://actual.test?query", "http", "actual.test", "/?query" }, { "GET", "web+demo:/opaque?query", "web+demo", null, "/opaque?query" },
                        { "GET", "web+demo://user:pass@actual.test/opaque", "web+demo", "user:pass@actual.test", "/opaque" } }) {
                    VirtualPipe pipe = open(manager);
                    FullHttpRequest source = new DefaultFullHttpRequest(version, HttpMethod.valueOf(sample[0]), sample[1]);
                    source.uri(sample[1], this.sensitive);
                    source.addHeader("host", "ignored.test", !this.sensitive);
                    source.addHeader("x-forwarded-proto", "ignored");
                    List<Http2Frame> frames = sendCopied(pipe, source);
                    try {
                        Http2Frame frame = findFrame(frames, Http2FrameType.HEADERS);
                        assertNotNull(frame, sample[1] + ": " + pipe.channelOutboundErrors());
                        HttpHeaders fields = decodeHeaderBlock(frame);
                        try {
                            assertField(fields, ":scheme", sample[2], this.sensitive);
                            assertField(fields, ":authority", sample[3], this.sensitive);
                            assertField(fields, ":path", sample[4], this.sensitive);
                            assertEquals("ignored", fields.getString("x-forwarded-proto"));
                            assertFalse(fields.containsHeader("host"));
                        } finally {
                            fields.release();
                        }
                        assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                    } finally {
                        free(frames);
                        pipe.channel().closeNow();
                    }
                }
            }
        });
    }

    @Test
    public void equivalentExplicitAuthorityDoesNotConflictWithAnAbsoluteHttpTarget() throws Throwable {
        autoCloseNeta(manager -> {
            for (String[] sample : new String[][] { { "http://actual.test/path", "ACTUAL.test:080", "actual.test", "http" }, { "https://actual.test/path", "%61ctual.test:00443", "actual.test", "https" }, { "http://actual.test:81/path", "ACTUAL.test:00081", "actual.test:81", "http" }, { "https://[2001:db8::1]:8443/path", "[2001:0DB8:0:0:0:0:0:1]:08443", "[2001:db8::1]:8443", "https" } }) {
                VirtualPipe pipe = open(manager);
                FullHttpRequest source = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, sample[0]);
                source.addHeader(":authority", sample[1], this.sensitive);
                List<Http2Frame> frames = sendCopied(pipe, source);
                try {
                    Http2Frame frame = findFrame(frames, Http2FrameType.HEADERS);
                    assertNotNull(frame, sample[0] + " / " + sample[1] + ": " + pipe.channelOutboundErrors());
                    HttpHeaders fields = decodeHeaderBlock(frame);
                    try {
                        assertField(fields, ":authority", sample[2], this.sensitive);
                        assertEquals(sample[3], fields.getString(":scheme"));
                        assertEquals("/path", fields.getString(":path"));
                    } finally {
                        fields.release();
                    }
                    assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                } finally {
                    free(frames);
                    pipe.channel().closeNow();
                }
            }
        });
    }

    @Test
    public void nativeHttp2PathsAndOriginFormKeepTheirExistingMeaning() throws Throwable {
        autoCloseNeta(manager -> {
            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
                for (String path : new String[] { "/query?next=https://ignored.test", "//ordinary-path" }) {
                    VirtualPipe pipe = open(manager);
                    FullHttpRequest source = new DefaultFullHttpRequest(version, HttpMethod.GET, path);
                    source.scheme("HtTp", this.sensitive);
                    source.addHeader("host", "actual.test", this.sensitive);
                    List<Http2Frame> frames = sendCopied(pipe, source);
                    try {
                        Http2Frame frame = findFrame(frames, Http2FrameType.HEADERS);
                        assertNotNull(frame);
                        HttpHeaders fields = decodeHeaderBlock(frame);
                        try {
                            assertField(fields, ":scheme", "http", this.sensitive);
                            assertField(fields, ":authority", "actual.test", this.sensitive);
                            assertField(fields, ":path", path, false);
                        } finally {
                            fields.release();
                        }
                    } finally {
                        free(frames);
                        pipe.channel().closeNow();
                    }
                }
            }
            VirtualPipe pipe = open(manager);
            FullHttpRequest source = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/https://opaque.example/path");
            source.scheme("web+demo", this.sensitive);
            List<Http2Frame> frames = sendCopied(pipe, source);
            try {
                HttpHeaders fields = decodeHeaderBlock(findFrame(frames, Http2FrameType.HEADERS));
                try {
                    assertEquals("web+demo", fields.getString(":scheme"));
                    assertEquals("/https://opaque.example/path", fields.getString(":path"));
                    assertFalse(fields.containsHeader(":authority"));
                    assertFalse(fields.containsHeader("host"));
                } finally {
                    fields.release();
                }
            } finally {
                free(frames);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void missingSchemeAndInvalidOrConflictingTargetsFailLocallyWithoutSendingAnIdleReset() throws Throwable {
        autoCloseNeta(manager -> {
            for (String[] sample : new String[][] { { "h2", "/", null }, { "h1", "/", null }, { "h1", "http://actual.test/path", "https" }, { "h1", "http://actual.test/path", null, "other.test" }, { "h1", "http://actual.test/path", null, "actual.test:81" }, { "h1", "http://actual.test/path", null, "user@actual.test" }, { "h1", "http://actual.test/path", null, "actual.test%" }, { "h1", "http://actual.test/path", null, "[broken" }, { "h1", "http://actual.test/path", null, "actual.test:not-a-port" }, { "h1", "web+demo://user@actual.test/path", null, "other@actual.test" },
                    { "h1", "http://actual.test/%GG", null }, { "h1", "http://[v.bad]/", null }, { "h1", "http://user@actual.test/", null }, { "h1", "web+demo:opaque?query", null }, { "h2", "https://opaque.example/path", "web+demo" }, { "h2", "https://actual.test/path", "https" } }) {
                VirtualPipe pipe = open(manager);
                FullHttpRequest source = new DefaultFullHttpRequest(StringUtils.equals(sample[0], "h1") ? HttpVersion.HTTP_1_1 : HttpVersion.HTTP_2_0, HttpMethod.GET, sample[1]);
                source.scheme(sample[2], this.sensitive);
                source.streamId(1);
                source.addHeader("host", "actual.test");
                if (sample.length > 3) {
                    source.addHeader(":authority", sample[3], this.sensitive);
                }
                List<Http2Frame> frames = sendCopied(pipe, source);
                try {
                    Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                    assertNotNull(reset, sample[0] + ": " + sample[1]);
                    assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
                    assertTrue(frames.stream().noneMatch(frame -> frame.streamId() == 1));
                    assertFalse(pipe.channel().isClose());
                } finally {
                    free(frames);
                }
                FullHttpRequest next = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/next");
                next.scheme("http").streamId(3);
                frames = sendCopied(pipe, next);
                try {
                    Http2Frame frame = findFrame(frames, Http2FrameType.HEADERS);
                    assertNotNull(frame);
                    assertEquals(3, frame.streamId());
                } finally {
                    free(frames);
                    pipe.channel().closeNow();
                }
            }
        });
    }

    @Test
    public void classicConnectDoesNotNeedOrGenerateSchemeAndPath() throws Throwable {
        autoCloseNeta(manager -> {
            VirtualPipe pipe = open(manager);
            FullHttpRequest source = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.CONNECT, "[::1]:443");
            source.uri(source.uri(), this.sensitive);
            List<Http2Frame> frames = sendCopied(pipe, source);
            try {
                HttpHeaders fields = decodeHeaderBlock(findFrame(frames, Http2FrameType.HEADERS));
                try {
                    assertField(fields, ":authority", "[::1]:443", this.sensitive);
                    assertFalse(fields.containsHeader(":scheme"));
                    assertFalse(fields.containsHeader(":path"));
                } finally {
                    fields.release();
                }
            } finally {
                free(frames);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void unicodeModelSchemeCannotBecomeAnAsciiScheme() throws Throwable {
        rejectScheme("/invalid", "\u212A", null);
    }

    @Test
    public void unicodePseudoSchemeCannotBecomeAnAsciiScheme() throws Throwable {
        rejectScheme("/invalid", null, "\u212A");
    }

    @Test
    public void validModelSchemeCannotHideAnInvalidPseudoScheme() throws Throwable {
        rejectScheme("/invalid", "k", "\u212A");
    }

    @Test
    public void absoluteTargetCannotHideAnInvalidModelScheme() throws Throwable {
        rejectScheme("k://actual.test/invalid", "\u212A", null);
    }

    @Test
    public void absoluteTargetCannotHideAnInvalidPseudoScheme() throws Throwable {
        rejectScheme("k://actual.test/invalid", null, "\u212A");
    }

    private void rejectScheme(String path, String modelScheme, String pseudoScheme) throws Throwable {
        autoCloseNeta(manager -> {
            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
                if (version == HttpVersion.HTTP_2_0 && !path.startsWith("/")) {
                    continue;
                }

                VirtualPipe pipe = open(manager);
                try {
                    FullHttpRequest source = new DefaultFullHttpRequest(version, HttpMethod.GET, path);
                    source.scheme(modelScheme, this.sensitive).streamId(1);
                    source.addHeader("host", "actual.test");
                    if (pseudoScheme != null) {
                        source.addHeader(":scheme", pseudoScheme, this.sensitive);
                    }
                    List<Http2Frame> frames = sendCopied(pipe, source);
                    try {
                        Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                        assertNotNull(reset, version + " / " + path + " / " + modelScheme + " / " + pseudoScheme);
                        assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
                        assertFalse(reset.isRemote());
                        assertTrue(frames.stream().noneMatch(frame -> frame.streamId() == 1));
                        assertFalse(pipe.channel().isClose());
                    } finally {
                        free(frames);
                    }
                    FullHttpRequest next = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/next");
                    next.scheme("WEB+Demo-1.0", this.sensitive).streamId(3);
                    frames = sendCopied(pipe, next);
                    try {
                        Http2Frame frame = findFrame(frames, Http2FrameType.HEADERS);
                        assertNotNull(frame);
                        assertEquals(3, frame.streamId());
                        HttpHeaders fields = decodeHeaderBlock(frame);
                        try {
                            assertField(fields, ":scheme", "web+demo-1.0", this.sensitive);
                        } finally {
                            fields.release();
                        }
                    } finally {
                        free(frames);
                    }
                } finally {
                    pipe.channel().closeNow();
                }
            }
        });
    }

    private VirtualPipe open(NetManager manager) throws Throwable {
        ProtoConfig limits = new ProtoConfig();
        if (this.oneSlot) {
            limits.setRcvSlotSize(1);
            limits.setSndSlotSize(1);
        }
        return openVirtualPipe(manager, ctx -> ctx.addLast("h2", limits, new Http2ObjectDuplex(false)), VrtSoConfig.asClient());
    }

    private List<Http2Frame> sendCopied(VirtualPipe pipe, FullHttpRequest source) throws Throwable {
        long streamId = source.streamId() == 0 ? 1 : source.streamId();
        DefaultHttpRequest line = new DefaultHttpRequest(source);
        line.streamId(streamId);
        DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
        fields.appendHeaders(source).streamId(streamId);
        source.release();
        if (!this.staged) {
            FullHttpRequest full = new DefaultFullHttpRequest(line, new HttpHeaders[] { fields }, ByteBuf.EMPTY);
            fields.release();
            return sendAndOutBound(pipe, full);
        }

        List<Http2Frame> frames = new ArrayList<>(sendAndOutBound(pipe, line));
        frames.addAll(sendAndOutBound(pipe, fields));
        frames.addAll(sendAndOutBound(pipe, new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(streamId)));
        return frames;
    }

    private static void assertField(HttpHeaders fields, String name, String value, boolean sensitive) {
        assertEquals(value, fields.getString(name), name);
        List<Boolean> flags = new ArrayList<>();
        fields.forEachHeader((field, ignored, flag) -> {
            if (StringUtils.equals(field, name)) {
                flags.add(flag);
            }
        });
        assertEquals(value == null ? List.of() : List.of(sensitive), flags, name);
    }
}
