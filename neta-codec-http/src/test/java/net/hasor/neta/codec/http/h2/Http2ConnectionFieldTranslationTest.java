/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.zip.GZIPOutputStream;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "request={0},staged={1},oneSlot={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2ConnectionFieldTranslationTest extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean request : new boolean[] { false, true }) {
            for (boolean staged : new boolean[] { false, true }) {
                for (boolean oneSlot : new boolean[] { false, true })
                    result.add(new Object[] { request, staged, oneSlot });
            }
        }

        return result;
    }

    private final boolean request;
    private final boolean staged;
    private final boolean oneSlot;

    public Http2ConnectionFieldTranslationTest(boolean request, boolean staged, boolean oneSlot) {
        this.request = request;
        this.staged = staged;
        this.oneSlot = oneSlot;
    }

    @Test
    public void translationRequiresAppliedTransferCodingToBeDecoded() throws Throwable {
        this.checkTransferCodingTranslation(true);
    }

    @Test
    public void translationKeepsContentCodingAndRemovesChunkedFraming() throws Throwable {
        this.checkTransferCodingTranslation(false);
    }

    private void checkTransferCodingTranslation(boolean transferCoded) throws Throwable {
        byte[] plain = "The requested representation".getBytes(StandardCharsets.US_ASCII);
        ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(compressed)) {
            gzip.write(plain);
        }
        byte[] gzipBytes = compressed.toByteArray();

        autoCloseNeta(manager -> {
            ProtoConfig config = new ProtoConfig();
            if (this.oneSlot) {
                config.setRcvSlotSize(1);
                config.setSndSlotSize(1);
            }
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> ctx.addLast("h2", config, new Http2ObjectDuplex(!this.request)), this.request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
            try {
                if (!this.request) {
                    prepareHttp2ResponseEncoder(pipe, 1);
                }

                List<Http2Frame> frames = sendAndOutBound(pipe, (Object[]) this.transferCodingMessage(gzipBytes, transferCoded));
                try {
                    List<Http2Frame> fields = frames.stream().filter(frame -> frame.type() == Http2FrameType.HEADERS).toList();
                    List<Http2Frame> data = frames.stream().filter(frame -> frame.type() == Http2FrameType.DATA).toList();
                    Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                    if (transferCoded) {
                        assertNotNull(reset);
                        assertEquals(1, reset.streamId());
                        assertTrue(fields.isEmpty());
                        assertTrue(data.isEmpty());
                    } else {
                        assertNull(reset);
                        assertEquals(1, fields.size());
                        Http2Frame frame = fields.get(0);
                        HttpHeaders decoded = new HpackDecoder(4096, 8192).decode(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                        try {
                            assertNull(decoded.getString("transfer-encoding"));
                            assertEquals("gzip", decoded.getString("content-encoding"));
                        } finally {
                            decoded.release();
                        }

                        assertEquals(1, data.size());
                        Http2Frame content = data.get(0);
                        byte[] payload = Arrays.copyOfRange(content.payload(), content.payloadOffset(), content.payloadOffset() + content.payloadLength());
                        assertArrayEquals(gzipBytes, payload);
                        assertTrue(Http2Flags.endStream(content.flags()));
                    }
                    assertFalse(pipe.channel().isClose());
                } finally {
                    free(frames);
                }
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    private HttpObject[] transferCodingMessage(byte[] gzip, boolean transferCoded) {
        ByteBuf body = ByteBuf.wrap(gzip);
        HttpHeaders full = this.request ? new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/", body) : new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, body);
        full.streamId(1);
        if (this.request) {
            ((HttpRequest) full).scheme("https");
        }
        if (transferCoded) {
            full.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "gZiP");
        } else {
            full.addHeader(HttpHeaderNames.CONTENT_ENCODING, "gzip");
        }

        // The HTTP/1 decoder dechunks the body before producing these objects.
        // The aggregator additionally removes the chunked marker from a full message.
        if (!this.staged) {
            if (!transferCoded) {
                full.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(gzip.length));
            }
            return new HttpObject[] { full };
        }

        full.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "ChUnKeD");
        HttpObject start = this.request ? new DefaultHttpRequest((HttpRequest) full) : new DefaultHttpResponse((HttpResponse) full);
        HttpHeaders headers = new DefaultLastHttpHeaders().appendHeaders(full).streamId(1);
        body.retain();
        full.release();
        return new HttpObject[] { start, headers, new DefaultLastHttpContent(body).streamId(1) };
    }

    @Test
    public void invalidConnectionOptionsAreRejectedBeforeFieldRemoval() throws Throwable {
        autoCloseNeta(manager -> {
            ProtoConfig config = new ProtoConfig();
            if (this.oneSlot) {
                config.setRcvSlotSize(1);
                config.setSndSlotSize(1);
            }
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> ctx.addLast("h2", config, new Http2ObjectDuplex(!this.request)), this.request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
            HpackDecoder decoder = new HpackDecoder(4096, 8192);

            try {
                int id = 1;
                for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                    for (String option : new String[] { "\u212A-Hop", "\u000bX-Hop", "\"X-Hop\"", "X-Hop;foo", "X Hop", "X-Hop\u007f", "X-Hop\u00a0", "X-Hop\r\n", ":authority", "X-Hop/next" }) {
                        if (!this.request) {
                            prepareHttp2ResponseEncoder(pipe, id);
                        }
                        pipe.channelEvents().clear();
                        ByteBuf body = ascii("abc");
                        body.retain();
                        HttpHeaders message = this.request ? new DefaultFullHttpRequest(version, HttpMethod.POST, "/", body) : new DefaultFullHttpResponse(version, HttpStatus.OK, body);
                        message.streamId(id);
                        if (this.request) {
                            ((HttpRequest) message).scheme("https");
                        }
                        message.addHeader("Connection", "X-First").addHeader("connection", option);
                        message.addHeader("k-hop", "must-not-be-aliased").addHeader("x-hop", "must-not-be-trimmed");
                        List<Http2Frame> frames;
                        if (this.staged) {
                            HttpObject line = this.request ? new DefaultHttpRequest((HttpRequest) message) : new DefaultHttpResponse((HttpResponse) message);
                            HttpHeaders fields = new DefaultLastHttpHeaders().appendHeaders(message);
                            fields.streamId(id);
                            message.release();
                            frames = sendAndOutBound(pipe, line, fields);
                        } else {
                            frames = sendAndOutBound(pipe, message);
                        }
                        try {
                            Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                            assertNotNull(reset, "invalid Connection option was accepted: " + option);
                            assertEquals(id, reset.streamId());
                            assertFalse(reset.isRemote());
                            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
                            assertNull(findEvent(pipe.channelEvents(), Http2GoawayEvent.class));
                            for (Http2Frame frame : frames) {
                                assertFalse(frame.type() == Http2FrameType.HEADERS || frame.type() == Http2FrameType.DATA);
                            }
                            assertEquals(1, body.refCnt(), "only the application's body reference remains");
                        } finally {
                            free(frames);
                            body.release();
                        }
                        id += 2;
                        if (!this.request) {
                            prepareHttp2ResponseEncoder(pipe, id);
                        }
                        pipe.channelEvents().clear();
                        HttpHeaders successor = this.request ? new DefaultFullHttpRequest(version, HttpMethod.GET, "/next") : new DefaultFullHttpResponse(version, HttpStatus.OK, ByteBuf.EMPTY);
                        successor.streamId(id);
                        if (this.request) {
                            ((HttpRequest) successor).scheme("https");
                        }
                        successor.addHeader("k-hop", "preserved").addHeader("x-first", "preserved");
                        frames = sendAndOutBound(pipe, successor);
                        try {
                            int sections = 0;
                            for (Http2Frame frame : frames) {
                                if (frame.type() != Http2FrameType.HEADERS) {
                                    continue;
                                }

                                HttpHeaders fields = decoder.decode(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                                try {
                                    assertEquals("preserved", fields.getString("k-hop"));
                                    assertEquals("preserved", fields.getString("x-first"));
                                    sections++;
                                } finally {
                                    fields.release();
                                }
                            }

                            assertEquals(1, sections);
                            assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                            assertFalse(pipe.channel().isClose());
                        } finally {
                            free(frames);
                        }
                        id += 2;
                    }
                }
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void connectionOptionsApplyToTrailersAndStayWithinTheirStream() throws Throwable {
        autoCloseNeta(manager -> {
            ProtoConfig config = new ProtoConfig();
            if (this.oneSlot) {
                config.setRcvSlotSize(1);
                config.setSndSlotSize(1);
            }
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> ctx.addLast("h2", config, new Http2ObjectDuplex(!this.request)), this.request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
            HpackDecoder decoder = new HpackDecoder(4096, 8192);

            try {
                int id = 1;
                for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                    for (boolean onlyRemoved : new boolean[] { false, true }) {
                        for (boolean nominated : new boolean[] { true, false }) {
                            if (!this.request) {
                                prepareHttp2ResponseEncoder(pipe, id);
                            }
                            ByteBuf body = ascii("abc");
                            HttpHeaders full = this.request ? new DefaultFullHttpRequest(version, HttpMethod.POST, "/", body) : new DefaultFullHttpResponse(version, HttpStatus.OK, body);
                            full.streamId(id);
                            if (this.request) {
                                ((HttpRequest) full).scheme("https");
                            }
                            full.addHeader("content-length", "3");
                            if (nominated) {
                                full.addHeader("Connection", " , X-Hop, \tX-Second ,");
                                full.addHeader("cOnNeCtIoN", "X-HOP, K-Hop, X-Tok!#$%&'*+-.^_`|~09");
                            } else {
                                full.addHeader("Connection", " , \t , ");
                            }
                            full.addHeader("x-hop", "initial");
                            full.addHeader("k-hop", "initial").addHeader("x-tok!#$%&'*+-.^_`|~09", "initial");
                            HttpHeaders trailers = this.request ? ((FullHttpRequest) full).trailingHeaders() : ((FullHttpResponse) full).trailingHeaders();
                            trailers.addHeader("X-Hop", "secret", true).addHeader("x-second", "second");
                            if (!onlyRemoved) {
                                trailers.addHeader("x-end", "visible", true);
                            }
                            List<Http2Frame> frames;
                            if (this.staged) {
                                HttpObject line = this.request ? new DefaultHttpRequest((HttpRequest) full) : new DefaultHttpResponse((HttpResponse) full);
                                HttpHeaders initial = new DefaultLastHttpHeaders().appendHeaders(full);
                                HttpHeaders tail = new DefaultTrailerHttpHeaders().appendHeaders(trailers);
                                initial.streamId(id);
                                tail.streamId(id);
                                body.retain();
                                full.release();
                                frames = sendAndOutBound(pipe, line, initial, new DefaultHttpContent(body).streamId(id), tail, new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(id));
                            } else {
                                frames = sendAndOutBound(pipe, full);
                            }
                            try {
                                int sections = 0;
                                for (Http2Frame frame : frames) {
                                    if (frame.type() != Http2FrameType.HEADERS) {
                                        continue;
                                    }

                                    HttpHeaders fields = decoder.decode(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                                    try {
                                        assertFalse(fields.containsHeader("connection"));
                                        assertEquals(nominated ? null : sections == 0 ? "initial" : "secret", fields.getString("x-hop"));
                                        if (sections == 0) {
                                            assertEquals(nominated ? null : "initial", fields.getString("k-hop"));
                                            assertEquals(nominated ? null : "initial", fields.getString("x-tok!#$%&'*+-.^_`|~09"));
                                        }
                                        if (sections++ == 1) {
                                            assertEquals(nominated ? null : "second", fields.getString("x-second"));
                                            assertEquals(onlyRemoved ? null : "visible", fields.getString("x-end"));
                                            fields.forEachHeader((name, value, sensitive) -> {
                                                if (StringUtils.equals(name, "x-end") || StringUtils.equals(name, "x-hop")) {
                                                    assertTrue(sensitive);
                                                }
                                            });
                                            assertTrue(Http2Flags.endStream(frame.flags()));
                                        }
                                    } finally {
                                        fields.release();
                                    }
                                }

                                assertEquals(2, sections);
                                assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                                assertEquals(0, body.refCnt());
                            } finally {
                                free(frames);
                            }
                            id += 2;
                        }
                    }
                }
            } finally {
                pipe.channel().closeNow();
            }
        });
    }
}
