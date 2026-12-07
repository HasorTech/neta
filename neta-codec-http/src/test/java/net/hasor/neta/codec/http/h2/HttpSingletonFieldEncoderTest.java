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

@ParameterizedClass(name = "version={0},request={1},staged={2},oneSlot={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpSingletonFieldEncoderTest extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        List<Object[]> values = new ArrayList<>();
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            for (boolean request : new boolean[] { true, false }) {
                for (boolean staged : new boolean[] { true, false }) {
                    for (boolean oneSlot : new boolean[] { true, false })
                        values.add(new Object[] { version, request, staged, oneSlot });
                }
            }
        }

        return values;
    }

    private final HttpVersion version;
    private final boolean     request;
    private final boolean     staged;
    private final boolean     oneSlot;

    public HttpSingletonFieldEncoderTest(HttpVersion version, boolean request, boolean staged, boolean oneSlot) {
        this.version = version;
        this.request = request;
        this.staged = staged;
        this.oneSlot = oneSlot;
    }

    @Test
    public void singletonDuplicatesFailEvenWhenEqualAndSplitAcrossObjects() throws Throwable {
        String[][] fields = { { "Content-Type", "text/plain" }, { "Content-Location", "/resource" }, { "Content-Range", "bytes 0-2/3" }, { "Date", "Tue, 15 Nov 1994 08:12:31 GMT" }, { "ETag", "\"one\"" }, { "Last-Modified", "Tue, 15 Nov 1994 08:12:31 GMT" }, { "Authorization", "Basic YTpi" }, { "Proxy-Authorization", "Basic YTpi" }, { "From", "user@example.test" }, { "Referer", "https://example.test/" }, { "User-Agent", "example/1" }, { "Server", "example/1" }, { "Location", "/next" }, { "Retry-After", "10" }, { "Max-Forwards", "10" }, { "If-Modified-Since", "Tue, 15 Nov 1994 08:12:31 GMT" },
                { "If-Unmodified-Since", "Tue, 15 Nov 1994 08:12:31 GMT" }, { "If-Range", "\"one\"" }, { "Range", "bytes=0-2" }, { "Age", "10" }, { "Expires", "Tue, 15 Nov 1994 08:12:31 GMT" } };
        for (String[] field : fields)
            reject(field[0], field[1]);
        if (!h2()) {
            reject("Cookie", "one=1");
        }
    }

    private void reject(String name, String value) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (oneSlot) {
                    limits.setSndSlotSize(1);
                    limits.setRcvSlotSize(1);
                }
                if (h2()) {
                    ctx.addLast("h2", limits, new Http2ObjectDuplex(!request));
                } else {
                    ctx.addLastEncoder("h1", limits, request ? new HttpRequestEncoder() : new HttpResponseEncoder());
                }
            }, request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
            ByteBuf body = staged ? ByteBuf.EMPTY : ascii("abc");

            try {
                if (h2() && !request) {
                    prepareHttp2ResponseEncoder(pipe, 1);
                }
                HttpObject[] parts;
                if (staged) {
                    HttpObject start = request ? new DefaultHttpRequest(version, HttpMethod.POST, "/").scheme("https") : new DefaultHttpResponse(version, HttpStatus.OK);
                    start.streamId(1);
                    DefaultHttpHeaders first = new DefaultHttpHeaders();
                    first.streamId(1);
                    first.addHeader("host", "example.test");
                    first.addHeader("content-length", "3");
                    first.addHeader(name, value);
                    free(sendAndOutBound(pipe, start, first));
                    DefaultLastHttpHeaders last = new DefaultLastHttpHeaders();
                    last.streamId(1);
                    last.addHeader(StringUtils.upperCase(name, Locale.ROOT), value);
                    parts = new HttpObject[] { last };
                } else {
                    HttpObject full = full(1, body);
                    ((HttpHeaders) full).addHeader(name, value);
                    ((HttpHeaders) full).addHeader(StringUtils.upperCase(name, Locale.ROOT), value);
                    parts = new HttpObject[] { full };
                }
                if (h2()) {
                    pipe.channel().sendData(parts).get();
                    Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                    assertNotNull(reset, name);
                    assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
                    List<Http2Frame> output = drainQueue(pipe.channelOutbound());
                    try {
                        assertFalse(output.stream().anyMatch(frame -> frame.type() == Http2FrameType.HEADERS || frame.type() == Http2FrameType.DATA), name);
                    } finally {
                        free(output);
                    }
                    assertFalse(pipe.channel().isClose());
                    if (!request) {
                        prepareHttp2ResponseEncoder(pipe, 3);
                    }
                    List<Http2Frame> following = sendAndOutBound(pipe, full(3, ByteBuf.EMPTY));
                    try {
                        assertTrue(following.stream().anyMatch(frame -> frame.streamId() == 3 && Http2Flags.endStream(frame.flags())));
                    } finally {
                        free(following);
                    }
                } else {
                    ExecutionException error = assertThrows(ExecutionException.class, () -> pipe.channel().sendData(parts).get(), name);
                    assertInstanceOf(HttpProtocolStateException.class, error.getCause(), error.toString());
                    assertTrue(error.getCause().getMessage().contains("duplicate"), error.getCause().getMessage());
                    List<ByteBuf> output = drainQueue(pipe.channelOutbound());
                    try {
                        assertTrue(output.isEmpty(), name);
                    } finally {
                        free(output);
                    }
                    assertTrue(pipe.channel().isClose());
                }
                if (!staged) {
                    assertEquals(0, body.refCnt(), name);
                }
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void listFieldsAndSetCookieOrSplitH2CookieRetainTheirValues() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (oneSlot) {
                    limits.setSndSlotSize(1);
                    limits.setRcvSlotSize(1);
                }
                if (h2()) {
                    ctx.addLast("h2", limits, new Http2ObjectDuplex(!request));
                } else {
                    ctx.addLastEncoder("h1", limits, request ? new HttpRequestEncoder() : new HttpResponseEncoder());
                }
            }, request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
            try {
                if (h2() && !request) {
                    prepareHttp2ResponseEncoder(pipe, 1);
                }
                ByteBuf body = ascii("abc");
                HttpObject[] parts;
                HttpHeaders fields;
                HttpHeaders last;
                if (staged) {
                    HttpObject start = request ? new DefaultHttpRequest(version, HttpMethod.POST, "/").scheme("https") : new DefaultHttpResponse(version, HttpStatus.OK);
                    start.streamId(1);
                    fields = new DefaultHttpHeaders();
                    fields.streamId(1);
                    fields.addHeader("host", "example.test");
                    fields.addHeader("content-length", "3");
                    last = new DefaultLastHttpHeaders();
                    last.streamId(1);
                    HttpContent end = new DefaultLastHttpContent(body);
                    end.streamId(1);
                    parts = new HttpObject[] { start, fields, last, end };
                } else {
                    HttpObject full = full(1, body);
                    fields = (HttpHeaders) full;
                    last = fields;
                    parts = new HttpObject[] { full };
                }
                fields.addHeader("content-type", "text/plain");
                fields.addHeader("cache-control", "no-cache");
                last.addHeader("Cache-Control", "no-store");
                String cookie = request ? "cookie" : "set-cookie";
                fields.addHeader(cookie, "one=1");
                if (!request || h2()) {
                    last.addHeader(cookie, "two=2");
                }
                if (h2()) {
                    List<Http2Frame> output = sendAndOutBound(pipe, (Object[]) parts);
                    try {
                        HttpHeaders decoded = decodeHeaderBlock(findFrame(output, Http2FrameType.HEADERS));
                        try {
                            assertEquals(List.of("no-cache", "no-store"), decoded.getValues("cache-control"));
                            assertEquals(List.of("one=1", "two=2"), decoded.getValues(cookie));
                        } finally {
                            decoded.release();
                        }
                    } finally {
                        free(output);
                    }
                } else {
                    List<ByteBuf> output = sendAndOutBound(pipe, (Object[]) parts);
                    try {
                        StringBuilder wire = new StringBuilder();
                        for (ByteBuf part : output)
                            wire.append(part.getString(0, part.readableBytes(), StandardCharsets.US_ASCII));

                        assertTrue(wire.toString().contains("cache-control: no-cache\r\n"));
                        assertTrue(wire.toString().contains("Cache-Control: no-store\r\n"));
                        if (!request) {
                            assertTrue(wire.toString().contains("set-cookie: one=1\r\n"));
                            assertTrue(wire.toString().contains("set-cookie: two=2\r\n"));
                        }
                    } finally {
                        free(output);
                    }
                }

                assertTrue(pipe.channelOutboundErrors().isEmpty());
                assertEquals(0, body.refCnt());
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    private HttpObject full(long id, ByteBuf body) {
        HttpObject result = request ? new DefaultFullHttpRequest(version, HttpMethod.POST, "/", body).scheme("https") : new DefaultFullHttpResponse(version, HttpStatus.OK, body);
        result.streamId(id);
        ((HttpHeaders) result).addHeader("host", "example.test");
        ((HttpHeaders) result).addHeader("content-length", Integer.toString(body.readableBytes()));
        return result;
    }

    private boolean h2() {
        return version == HttpVersion.HTTP_2_0;
    }
}
