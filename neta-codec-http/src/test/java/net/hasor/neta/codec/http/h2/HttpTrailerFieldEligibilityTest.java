/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutionException;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "h2={0},request={1},staged={2},oneSlot={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpTrailerFieldEligibilityTest extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean h2 : new boolean[] { false, true }) {
            for (boolean request : new boolean[] { false, true }) {
                for (boolean staged : new boolean[] { false, true }) {
                    for (boolean oneSlot : new boolean[] { false, true })
                        result.add(new Object[] { h2, request, staged, oneSlot });
                }
            }
        }

        return result;
    }

    private final boolean h2;
    private final boolean request;
    private final boolean staged;
    private final boolean oneSlot;

    public HttpTrailerFieldEligibilityTest(boolean h2, boolean request, boolean staged, boolean oneSlot) {
        this.h2 = h2;
        this.request = request;
        this.staged = staged;
        this.oneSlot = oneSlot;
    }

    @Test
    public void headerOnlyFieldsCannotBeSentAsTrailers() throws Throwable {
        String[] names = { "Content-Type", "Content-Encoding", "Content-Range", "Host", "Content-Length", "Transfer-Encoding", "Connection", "Keep-Alive", "Proxy-Connection", "Upgrade", "TE", "Trailer", "Authorization", "Proxy-Authorization", "WWW-Authenticate", "Proxy-Authenticate", "Expect", "Range", "If-Range", "If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since", "Max-Forwards", "Cache-Control", "Pragma", "Age", "Expires", "Date", "Location", "Retry-After", "Vary" };
        assertHeaderOnlyTrailers(names);
    }

    @Test
    public void contentLanguageCannotBeSentAsATrailer() throws Throwable {
        assertHeaderOnlyTrailers(new String[] { "Content-Language" });
    }

    @Test
    public void contentLocationCannotBeSentAsATrailer() throws Throwable {
        assertHeaderOnlyTrailers(new String[] { "Content-Location" });
    }

    @Test
    public void allowCannotBeSentAsATrailer() throws Throwable {
        assertHeaderOnlyTrailers(new String[] { "Allow" });
    }

    @Test
    public void acceptCannotBeSentAsATrailer() throws Throwable {
        assertHeaderOnlyTrailers(new String[] { "Accept" });
    }

    @Test
    public void acceptCharsetCannotBeSentAsATrailer() throws Throwable {
        assertHeaderOnlyTrailers(new String[] { "Accept-Charset" });
    }

    @Test
    public void acceptEncodingCannotBeSentAsATrailer() throws Throwable {
        assertHeaderOnlyTrailers(new String[] { "Accept-Encoding" });
    }

    @Test
    public void acceptLanguageCannotBeSentAsATrailer() throws Throwable {
        assertHeaderOnlyTrailers(new String[] { "Accept-Language" });
    }

    @Test
    public void lastModifiedCannotBeSentAsATrailer() throws Throwable {
        assertHeaderOnlyTrailers(new String[] { "Last-Modified" });
    }

    @Test
    public void fromCannotBeSentAsATrailer() throws Throwable {
        assertHeaderOnlyTrailers(new String[] { "From" });
    }

    @Test
    public void refererCannotBeSentAsATrailer() throws Throwable {
        assertHeaderOnlyTrailers(new String[] { "Referer" });
    }

    @Test
    public void userAgentCannotBeSentAsATrailer() throws Throwable {
        assertHeaderOnlyTrailers(new String[] { "User-Agent" });
    }

    @Test
    public void serverCannotBeSentAsATrailer() throws Throwable {
        assertHeaderOnlyTrailers(new String[] { "Server" });
    }

    @Test
    public void viaCannotBeSentAsATrailer() throws Throwable {
        assertHeaderOnlyTrailers(new String[] { "Via" });
    }

    @Test
    public void cookieFieldsCannotBeSentAsTrailers() throws Throwable {
        String name = this.request ? "Cookie" : "Set-Cookie";
        String value = this.request ? "session=late" : "session=late; Path=/";
        assertHeaderOnlyTrailers(new String[] { name }, value);
    }

    private void assertHeaderOnlyTrailers(String[] names) throws Throwable {
        assertHeaderOnlyTrailers(names, "invalid");
    }

    private void assertHeaderOnlyTrailers(String[] names, String value) throws Throwable {
        for (String name : names) {
            for (String spelling : new String[] { name, StringUtils.upperCase(name, Locale.ROOT) }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta);
                    ByteBuf body = ascii("abc");

                    try {
                        if (h2 && !request) {
                            prepareHttp2ResponseEncoder(pipe, 1);
                        }
                        HttpObject message = message(pipe, 1, body, spelling, value);
                        if (h2) {
                            pipe.channel().sendData(message).get();
                            Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                            assertNotNull(reset, spelling);
                            assertEquals(1, reset.streamId());
                            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
                            assertFalse(reset.isRemote());
                            List<Http2Frame> output = drainQueue(pipe.channelOutbound());
                            try {
                                assertFalse(output.stream().anyMatch(frame -> frame.type() == Http2FrameType.HEADERS || frame.type() == Http2FrameType.DATA));
                                assertEquals(staged || !request, findFrame(output, Http2FrameType.RST_STREAM) != null);
                            } finally {
                                free(output);
                            }
                            assertFalse(pipe.channel().isClose());
                            if (!request) {
                                prepareHttp2ResponseEncoder(pipe, 3);
                            }
                            HttpObject good = full(3, ByteBuf.EMPTY);
                            List<Http2Frame> next = sendAndOutBound(pipe, good);

                            try {
                                assertTrue(next.stream().anyMatch(frame -> frame.streamId() == 3 && Http2Flags.endStream(frame.flags())));
                            } finally {
                                free(next);
                            }
                        } else {
                            ExecutionException failure = assertThrows(ExecutionException.class, () -> pipe.channel().sendData(message).get(), spelling);
                            assertInstanceOf(HttpProtocolException.class, failure.getCause(), failure.toString());
                            List<ByteBuf> output = drainQueue(pipe.channelOutbound());
                            try {
                                assertTrue(output.isEmpty(), spelling);
                            } finally {
                                free(output);
                            }
                            assertTrue(pipe.channel().isClose());
                        }
                        assertEquals(0, body.refCnt(), spelling);
                    } finally {
                        pipe.channel().closeNow();
                    }
                });
            }
        }
    }

    @Test
    public void extensionAndIntegrityTrailersRemainSeparateAndUsable() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            ByteBuf body = ascii("abc");

            try {
                if (h2 && !request) {
                    prepareHttp2ResponseEncoder(pipe, 1);
                }
                HttpObject[] messages;
                TrailerHttpHeaders trailers;
                if (staged) {
                    HttpObject start = request ? new DefaultHttpRequest(version(), HttpMethod.POST, "/trailers").scheme("https") : new DefaultHttpResponse(version(), HttpStatus.OK);
                    DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                    fields.addHeader("host", "example.test");
                    fields.addHeader("x-shared", "initial");
                    if (!h2) {
                        fields.addHeader("transfer-encoding", "chunked");
                    }
                    trailers = new DefaultTrailerHttpHeaders();
                    messages = new HttpObject[] { start, fields, new DefaultHttpContent(body), trailers, new DefaultLastHttpContent(ByteBuf.EMPTY) };
                } else {
                    HttpObject full = full(1, body);
                    ((HttpHeaders) full).addHeader("x-shared", "initial");
                    trailers = trailers(full);
                    messages = new HttpObject[] { full };
                }
                for (HttpObject message : messages)
                    message.streamId(1);
                HttpHeaders initial = (HttpHeaders) messages[staged ? 1 : 0];
                initial.addHeader("content-language", "en");
                initial.addHeader("content-location", "/initial");
                initial.addHeader("allow", "GET, HEAD");
                String cookieName = this.request ? HttpHeaderNames.COOKIE : HttpHeaderNames.SET_COOKIE;
                String cookieValue = this.request ? "session=abc; theme=dark" : "session=abc; Path=/; HttpOnly";
                initial.addHeader(cookieName, cookieValue);
                String[][] headerOnly = { { "accept", "text/plain" }, { "accept-charset", "utf-8" }, { "accept-encoding", "identity" }, { "accept-language", "en" }, { "from", "admin@example.test" }, { "referer", "https://example.test/" }, { "user-agent", "neta-test/1" }, { "server", "neta-test/1" }, { "via", "1.1 relay.test" }, { "last-modified", "Tue, 15 Nov 1994 12:45:26 GMT" } };
                for (String[] field : headerOnly)
                    initial.addHeader(field[0], field[1]);
                trailers.addHeader("x-shared", "trailing");
                trailers.addHeader("Content-Digest", "sha-256=:YWJj:");
                if (!request) {
                    trailers.addHeader("ETag", "\"complete\"");
                    trailers.addHeader("Accept-Ranges", "bytes");
                    trailers.addHeader("Authentication-Info", "rspauth=example");
                    trailers.addHeader("Proxy-Authentication-Info", "rspauth=example");
                }
                if (h2) {
                    List<Http2Frame> output = sendAndOutBound(pipe, (Object[]) messages);
                    HpackDecoder decoder = new HpackDecoder(4096, 65536);
                    int sections = 0;

                    try {
                        for (Http2Frame frame : output) {
                            if (frame.type() != Http2FrameType.HEADERS) {
                                continue;
                            }

                            HttpHeaders fields = decoder.decode(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                            try {
                                if (sections == 0) {
                                    assertEquals("en", fields.getString("content-language"));
                                    assertEquals("/initial", fields.getString("content-location"));
                                    assertEquals("GET, HEAD", fields.getString("allow"));
                                    assertEquals(cookieValue, fields.getString(cookieName));
                                    for (String[] field : headerOnly)
                                        assertEquals(field[1], fields.getString(field[0]));
                                } else if (!request) {
                                    assertEquals("\"complete\"", fields.getString("etag"));
                                    assertEquals("bytes", fields.getString("accept-ranges"));
                                }
                                assertEquals(sections++ == 0 ? "initial" : "trailing", fields.getString("x-shared"));
                                if (Http2Flags.endStream(frame.flags())) {
                                    assertEquals("sha-256=:YWJj:", fields.getString("content-digest"));
                                    assertFalse(fields.containsHeader(cookieName));
                                }
                            } finally {
                                fields.release();
                            }
                        }
                        assertEquals(2, sections);
                        assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                    } finally {
                        free(output);
                    }
                } else {
                    List<ByteBuf> output = sendAndOutBound(pipe, (Object[]) messages);
                    try {
                        StringBuilder text = new StringBuilder();
                        for (ByteBuf part : output)
                            text.append(part.getString(0, part.readableBytes(), StandardCharsets.US_ASCII));

                        assertTrue(text.toString().contains("x-shared: initial\r\n"));
                        assertTrue(text.toString().contains("content-language: en\r\n"));
                        assertTrue(text.toString().contains("content-location: /initial\r\n"));
                        assertTrue(text.toString().contains("allow: GET, HEAD\r\n"));
                        String wire = text.toString();
                        int endOfHeaders = wire.indexOf("\r\n\r\n");
                        int cookieOffset = wire.indexOf("\r\n" + cookieName + ": " + cookieValue + "\r\n");
                        assertTrue(cookieOffset >= 0 && cookieOffset < endOfHeaders);
                        for (String[] field : headerOnly)
                            assertTrue(text.toString().contains(field[0] + ": " + field[1] + "\r\n"));
                        if (!request) {
                            assertTrue(text.toString().contains("ETag: \"complete\"\r\n"));
                            assertTrue(text.toString().contains("Accept-Ranges: bytes\r\n"));
                        }
                        assertTrue(text.toString().contains("0\r\nx-shared: trailing\r\nContent-Digest: sha-256=:YWJj:\r\n"));
                    } finally {
                        free(output);
                    }
                }
                assertEquals(0, body.refCnt());
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    private VirtualPipe open(net.hasor.neta.channel.NetManager manager) throws Throwable {
        return openVirtualPipe(manager, ctx -> {
            ProtoConfig limits = new ProtoConfig();
            if (oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            if (h2) {
                ctx.addLast("h2", limits, new Http2ObjectDuplex(!request));
            } else {
                ctx.addLastEncoder("h1", limits, request ? new HttpRequestEncoder() : new HttpResponseEncoder());
            }
        }, request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
    }

    private HttpObject message(VirtualPipe pipe, long stream, ByteBuf body, String name, String value) throws Throwable {
        if (!staged) {
            HttpObject full = full(stream, body);
            trailers(full).addHeader(name, value);
            return full;
        }

        HttpObject start = request ? new DefaultHttpRequest(version(), HttpMethod.POST, "/trailers").scheme("https") : new DefaultHttpResponse(version(), HttpStatus.OK);
        start.streamId(stream);
        DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
        fields.streamId(stream);
        fields.addHeader("host", "example.test");
        if (!h2) {
            fields.addHeader("transfer-encoding", "chunked");
        }
        DefaultHttpContent content = new DefaultHttpContent(body);
        content.streamId(stream);
        free(sendAndOutBound(pipe, start, fields, content));
        DefaultTrailerHttpHeaders trailer = new DefaultTrailerHttpHeaders();
        trailer.streamId(stream);
        trailer.addHeader(name, value);
        return trailer;
    }

    private HttpObject full(long stream, ByteBuf content) {
        HttpObject full = request ? new DefaultFullHttpRequest(version(), HttpMethod.POST, "/trailers", content).scheme("https") : new DefaultFullHttpResponse(version(), HttpStatus.OK, content);
        full.streamId(stream);
        ((HttpHeaders) full).addHeader("host", "example.test");
        return full;
    }

    private TrailerHttpHeaders trailers(HttpObject full) {
        return request ? ((FullHttpRequest) full).trailingHeaders() : ((FullHttpResponse) full).trailingHeaders();
    }

    private HttpVersion version() {
        return h2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
    }
}
