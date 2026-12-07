/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2RequestMethodSemanticsTest extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean oneSlot;

    public Http2RequestMethodSemanticsTest(boolean oneSlot) {
        this.oneSlot = oneSlot;
    }

    @Test
    public void fullTraceContentIsRejectedBeforeCompressionOrPublication() throws Throwable {
        for (boolean declared : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, false);
                ByteBuf body = ascii("x");
                DefaultFullHttpRequest request = request(HttpMethod.TRACE, body, 1);
                if (declared) {
                    request.addHeader("content-length", "1");
                }
                try {
                    reject(pipe, false, request);
                    assertTrue(body.isFree());
                    healthy(pipe, new HpackDecoder(4096, 8192));
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void stagedTraceCannotDeclareContentBeforeBodyArrives() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false);
            DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
            fields.addHeader("content-length", "1");
            fields.addHeader("x-shared", "dictionary-value");
            fields.streamId(1);
            try {
                free(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.TRACE, "/trace").scheme("https").streamId(1)));
                reject(pipe, false, fields);
                healthy(pipe, new HpackDecoder(4096, 8192));
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void traceSensitiveFieldsAreRejectedBeforeCompression() throws Throwable {
        for (String name : new String[] { "Authorization", "pRoXy-AuThOrIzAtIoN", "cOoKiE", "X-Private-Key" }) {
            for (boolean staged : new boolean[] { false, true }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta, false);
                    try {
                        HttpHeaders fields;
                        if (staged) {
                            free(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.TRACE, "/trace").scheme("https").streamId(1)));
                            fields = new DefaultLastHttpHeaders();
                        } else {
                            fields = request(HttpMethod.TRACE, ByteBuf.EMPTY, 1);
                        }
                        fields.addHeader(name, "private-test-value", StringUtils.equals(name, "X-Private-Key"));
                        reject(pipe, false, fields.streamId(1));
                        healthy(pipe, new HpackDecoder(4096, 8192));
                    } finally {
                        close(pipe);
                    }
                });
            }
        }
    }

    @Test
    public void traceCredentialPolicyDoesNotAffectOtherStreamsOrMethods() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false);
            HpackDecoder decoder = new HpackDecoder(4096, 8192);

            try {
                List<Http2Frame> first = sendAndOutBound(pipe, request(HttpMethod.TRACE, ByteBuf.EMPTY, 1));
                try {
                    checkHeaders(first, decoder, "TRACE");
                } finally {
                    free(first);
                }
                int id = 3;
                for (HttpMethod method : new HttpMethod[] { HttpMethod.GET, HttpMethod.valueOf("trace") }) {
                    DefaultFullHttpRequest request = request(method, ByteBuf.EMPTY, id);
                    request.addHeader("Authorization", "private-test-value");
                    request.addHeader("Cookie", "test=value");
                    request.addHeader("X-Private-Key", "custom-value", true);
                    List<Http2Frame> frames = sendAndOutBound(pipe, request);
                    try {
                        Http2Frame frame = findFrame(frames, Http2FrameType.HEADERS);
                        assertNotNull(frame);
                        HttpHeaders fields = decoder.decode(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                        try {
                            assertEquals(method.name(), fields.getString(":method"));
                            assertEquals("private-test-value", fields.getString("authorization"));
                            assertEquals("test=value", fields.getString("cookie"));
                            assertEquals("custom-value", fields.getString("x-private-key"));
                        } finally {
                            fields.release();
                        }
                    } finally {
                        free(frames);
                    }
                    id += 2;
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void traceSensitiveFieldsAreRejectedInFullAndStagedTrailers() throws Throwable {
        for (String name : new String[] { "Authorization", "Proxy-Authorization", "Cookie", "X-Private-Key" }) {
            for (boolean staged : new boolean[] { false, true }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta, false);
                    HpackDecoder decoder = new HpackDecoder(4096, 8192);

                    try {
                        if (staged) {
                            initial(pipe, decoder, HttpMethod.TRACE, false);
                            DefaultTrailerHttpHeaders trailers = new DefaultTrailerHttpHeaders();
                            trailers.addHeader(name, "private-test-value", StringUtils.equals(name, "X-Private-Key"));
                            reject(pipe, true, trailers.streamId(1));
                        } else {
                            DefaultFullHttpRequest full = request(HttpMethod.TRACE, ByteBuf.EMPTY, 1);
                            full.trailingHeaders().addHeader(name, "private-test-value", StringUtils.equals(name, "X-Private-Key"));
                            reject(pipe, false, full);
                        }
                        healthy(pipe, decoder);
                    } finally {
                        close(pipe);
                    }
                });
            }
        }
    }

    @Test
    public void stagedTraceRejectsActualContentAndKeepsSharedCompressionUsable() throws Throwable {
        for (boolean last : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, false);
                HpackDecoder decoder = new HpackDecoder(4096, 8192);

                try {
                    initial(pipe, decoder, HttpMethod.TRACE, false);
                    free(sendAndOutBound(pipe, new DefaultHttpContent(ByteBuf.EMPTY).streamId(1)));
                    ByteBuf body = ascii("x");
                    HttpContent content = last ? new DefaultLastHttpContent(body) : new DefaultHttpContent(body);
                    reject(pipe, true, content.streamId(1));
                    assertTrue(body.isFree());
                    healthy(pipe, decoder);
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void emptyTraceIsValidInFullAndStagedFormWithOrWithoutZeroLength() throws Throwable {
        for (boolean staged : new boolean[] { false, true }) {
            for (boolean declared : new boolean[] { false, true }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta, false);
                    HpackDecoder decoder = new HpackDecoder(4096, 8192);

                    try {
                        List<Http2Frame> frames;
                        if (staged) {
                            initial(pipe, decoder, HttpMethod.TRACE, declared);
                            frames = sendAndOutBound(pipe, new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1));
                        } else {
                            DefaultFullHttpRequest request = request(HttpMethod.TRACE, ByteBuf.EMPTY, 1);
                            if (declared) {
                                request.addHeader("content-length", "0");
                            }
                            frames = sendAndOutBound(pipe, request);
                            checkHeaders(frames, decoder, "TRACE");
                        }
                        try {
                            assertTrue(frames.stream().anyMatch(f -> f.streamId() == 1 && Http2Flags.endStream(f.flags())));
                            assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                        } finally {
                            free(frames);
                        }
                        healthy(pipe, decoder);
                    } finally {
                        close(pipe);
                    }
                });
            }
        }
    }

    @Test
    public void lowercaseExtensionMethodIsNotTrace() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false);
            try {
                List<Http2Frame> frames = sendAndOutBound(pipe, request(HttpMethod.valueOf("trace"), ascii("x"), 1));
                try {
                    checkHeaders(frames, new HpackDecoder(4096, 8192), "trace");
                    assertEquals(1, frames.stream().filter(f -> f.type() == Http2FrameType.DATA).mapToInt(Http2Frame::payloadLength).sum());
                    assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                } finally {
                    free(frames);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void responseToTraceMayContainContent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, true);
            HttpHeaders request = headers(":method", "TRACE", ":scheme", "https", ":authority", "example.test", ":path", "/trace");

            try {
                free(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, encodeHeaders(request))));

                List<Http2Frame> frames = sendAndOutBound(pipe, new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ascii("echo")).streamId(1));
                try {
                    assertEquals(4, frames.stream().filter(f -> f.type() == Http2FrameType.DATA).mapToInt(Http2Frame::payloadLength).sum());
                    assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                } finally {
                    free(frames);
                }
            } finally {
                request.release();
                close(pipe);
            }
        });
    }

    private VirtualPipe open(NetManager manager, boolean server) throws Throwable {
        VirtualPipe pipe = openVirtualPipe(manager, ctx -> {
            ProtoConfig limits = new ProtoConfig();
            if (this.oneSlot) {
                limits.setSndSlotSize(1);
            }
            ctx.addLastEncoder("bounded", limits, (context, src, dst) -> {
                while (src.hasMore() && dst.hasSlot()) {
                    dst.offerMessage(src.takeMessage());
                }
                return ProtoStatus.Next;
            });
            ctx.addLast("h2", new Http2ObjectDuplex(server));
        }, server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
        free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
        return pipe;
    }

    private static DefaultFullHttpRequest request(HttpMethod method, ByteBuf body, long id) {
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, method, "/trace", body);
        request.scheme("https");
        request.streamId(id);
        request.addHeader("x-shared", "dictionary-value");
        return request;
    }

    private void initial(VirtualPipe pipe, HpackDecoder decoder, HttpMethod method, boolean declared) throws Throwable {
        DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
        fields.addHeader("x-shared", "dictionary-value");
        if (declared) {
            fields.addHeader("content-length", "0");
        }

        List<Http2Frame> frames = sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_2_0, method, "/trace").scheme("https").streamId(1), fields.streamId(1));
        try {
            checkHeaders(frames, decoder, method.name());
        } finally {
            free(frames);
        }
    }

    private void healthy(VirtualPipe pipe, HpackDecoder decoder) throws Throwable {
        List<Http2Frame> frames = sendAndOutBound(pipe, request(HttpMethod.POST, ascii("ok"), 3));
        try {
            checkHeaders(frames, decoder, "POST");
            assertEquals(2, frames.stream().filter(f -> f.type() == Http2FrameType.DATA).mapToInt(Http2Frame::payloadLength).sum());
            assertFalse(pipe.channel().isClose());
        } finally {
            free(frames);
        }
    }

    @Test
    public void optionsAsteriskAndPathQueriesSurviveFullAndStagedEncoding() throws Throwable {
        for (boolean staged : new boolean[] { false, true }) {
            for (String target : new String[] { "*", "/", "/?", "/path?x=%2F" }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta, false);
                    HpackDecoder decoder = new HpackDecoder(4096, 8192);

                    try {
                        List<Http2Frame> frames;
                        if (staged) {
                            free(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.OPTIONS, target).scheme("https").streamId(1)));
                            DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                            fields.addHeader("x-shared", "dictionary-value");
                            frames = sendAndOutBound(pipe, fields.streamId(1));
                        } else {
                            DefaultFullHttpRequest request = request(HttpMethod.OPTIONS, ByteBuf.EMPTY, 1);
                            request.uri(target);
                            frames = sendAndOutBound(pipe, request);
                        }
                        try {
                            checkHeaders(frames, decoder, "OPTIONS", target);
                        } finally {
                            free(frames);
                        }
                        if (staged) {
                            frames = sendAndOutBound(pipe, new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1));
                            try {
                                assertTrue(frames.stream().anyMatch(f -> Http2Flags.endStream(f.flags())));
                            } finally {
                                free(frames);
                            }
                        }
                        assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                        healthy(pipe, decoder);
                    } finally {
                        close(pipe);
                    }
                });
            }
        }
    }

    @Test
    public void optionsContentRequiresAValidMediaType() throws Throwable {
        for (String type : new String[] { null, "", "text", "text/", "/plain", "text/plain, text/html", "text/plain; charset", "text/plain; charset =utf-8", "text/plain; charset=", "text/plain; a=\"unfinished", "multipart/mixed", "Multipart/Mixed; BoUnDaRy=\"\"", "multipart/form-data; boundary=\"bad \"", "multipart/mixed; boundary=bad*", "multipart/mixed; boundary=part; BOUNDARY=part", "multipart/mixed; boundary=" + "a".repeat(71) }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, false);
                ByteBuf body = ascii("x");
                body.retain();
                try {
                    DefaultFullHttpRequest request = request(HttpMethod.OPTIONS, body, 1);
                    if (type != null) {
                        request.addHeader("content-type", type);
                    }
                    reject(pipe, false, request);
                    assertEquals(1, body.refCnt());
                    healthy(pipe, new HpackDecoder(4096, 8192));
                } finally {
                    close(pipe);
                    body.release();
                }
            });
        }
    }

    @Test
    public void optionsUnknownLengthContentIsRejectedWithoutResettingSiblings() throws Throwable {
        for (String type : new String[] { null, "multipart/mixed" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, false);
                HpackDecoder decoder = new HpackDecoder(4096, 8192);

                try {
                    free(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.OPTIONS, "/").scheme("https").streamId(1)));
                    DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                    fields.addHeader("x-shared", "dictionary-value");
                    if (type != null) {
                        fields.addHeader("content-type", type);
                    }
                    List<Http2Frame> frames = sendAndOutBound(pipe, fields.streamId(1));
                    try {
                        checkHeaders(frames, decoder, "OPTIONS");
                    } finally {
                        free(frames);
                    }
                    reject(pipe, true, new DefaultLastHttpContent(ascii("x")).streamId(1));
                    healthy(pipe, decoder);
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void optionsDeclaredContentRequiresATypeBeforeHeaderPublication() throws Throwable {
        for (String type : new String[] { null, "multipart/mixed" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, false);
                try {
                    free(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.OPTIONS, "/").scheme("https").streamId(1)));
                    DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                    fields.addHeader("content-length", "1");
                    if (type != null) {
                        fields.addHeader("content-type", type);
                    }
                    reject(pipe, false, fields.streamId(1));
                    healthy(pipe, new HpackDecoder(4096, 8192));
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void optionsMultipartContentPreservesValidBoundariesAndAllowsEmptyRequests() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false);
            HpackDecoder decoder = new HpackDecoder(4096, 8192);
            int streamId = 1;
            try {
                for (boolean quoted : new boolean[] { false, true }) {
                    String boundary = quoted ? "part:two" : "part";
                    String type = quoted ? "Multipart/Mixed; BoUnDaRy=\"" + boundary + "\"" : "multipart/mixed; boundary=" + boundary;
                    String body = "--" + boundary + "\r\n\r\npayload\r\n--" + boundary + "--\r\n";
                    DefaultFullHttpRequest request = request(HttpMethod.OPTIONS, ascii(body), streamId);
                    request.addHeader("content-type", type).addHeader("content-length", Integer.toString(body.length()));
                    List<Http2Frame> frames = sendAndOutBound(pipe, request);
                    try {
                        Http2Frame head = findFrame(frames, Http2FrameType.HEADERS);
                        assertNotNull(head);
                        HttpHeaders fields = decoder.decode(head.payload(), head.payloadOffset(), head.payloadLength());
                        try {
                            assertEquals(type, fields.getString("content-type"));
                        } finally {
                            fields.release();
                        }

                        Http2Frame data = findFrame(frames, Http2FrameType.DATA);
                        assertNotNull(data);
                        assertEquals(body, new String(data.payload(), data.payloadOffset(), data.payloadLength(), StandardCharsets.US_ASCII));
                        assertTrue(Http2Flags.endStream(data.flags()));
                    } finally {
                        free(frames);
                    }
                    streamId += 2;
                }

                DefaultFullHttpRequest empty = request(HttpMethod.OPTIONS, ByteBuf.EMPTY, streamId);
                empty.addHeader("content-type", "multipart/mixed");
                List<Http2Frame> frames = sendAndOutBound(pipe, empty);
                try {
                    checkHeaders(frames, decoder, "OPTIONS");
                    assertNull(findFrame(frames, Http2FrameType.DATA));
                } finally {
                    free(frames);
                }
                assertTrue(pipe.channelOutboundErrors().isEmpty());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void optionsContentWithValidTypePreservesOctetsAndOtherMethods() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false);
            HpackDecoder decoder = new HpackDecoder(4096, 8192);
            int id = 1;

            try {
                for (String type : new String[] { "text/plain", "Application/Json; charset=utf-8", "text/plain; a=\"x;\\\"y\"", "text/plain; ; a=b;" }) {
                    DefaultFullHttpRequest request = request(HttpMethod.OPTIONS, ascii("x"), id);
                    request.addHeader("content-type", type);
                    List<Http2Frame> frames = sendAndOutBound(pipe, request);
                    try {
                        Http2Frame frame = findFrame(frames, Http2FrameType.HEADERS);
                        assertNotNull(frame);
                        HttpHeaders fields = decoder.decode(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                        try {
                            assertEquals(type, fields.getString("content-type"));
                        } finally {
                            fields.release();
                        }
                        assertEquals(1, frames.stream().filter(f -> f.type() == Http2FrameType.DATA).mapToInt(Http2Frame::payloadLength).sum());
                    } finally {
                        free(frames);
                    }
                    id += 2;
                }
                for (HttpMethod method : new HttpMethod[] { HttpMethod.POST, HttpMethod.valueOf("options"), HttpMethod.OPTIONS }) {
                    boolean empty = method == HttpMethod.OPTIONS;
                    List<Http2Frame> frames = sendAndOutBound(pipe, request(method, empty ? ByteBuf.EMPTY : ascii("x"), id));

                    try {
                        checkHeaders(frames, decoder, method.name());
                    } finally {
                        free(frames);
                    }
                    id += 2;
                }

                assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                assertFalse(pipe.channel().isClose());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void otherMethodsCannotUseAsteriskEvenWithDifferentOptionsCase() throws Throwable {
        for (boolean staged : new boolean[] { false, true }) {
            for (HttpMethod method : new HttpMethod[] { HttpMethod.GET, HttpMethod.valueOf("options") }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta, false);
                    try {
                        if (staged) {
                            free(sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_2_0, method, "*").scheme("https").streamId(1)));
                            DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                            fields.addHeader("x-shared", "dictionary-value");
                            reject(pipe, false, fields.streamId(1));
                        } else {
                            DefaultFullHttpRequest request = request(method, ByteBuf.EMPTY, 1);
                            request.uri("*");
                            reject(pipe, false, request);
                        }
                        healthy(pipe, new HpackDecoder(4096, 8192));
                    } finally {
                        close(pipe);
                    }
                });
            }
        }
    }

    private static void checkHeaders(List<Http2Frame> frames, HpackDecoder decoder, String method) {
        checkHeaders(frames, decoder, method, null);
    }

    private static void checkHeaders(List<Http2Frame> frames, HpackDecoder decoder, String method, String target) {
        Http2Frame frame = findFrame(frames, Http2FrameType.HEADERS);
        assertNotNull(frame);
        HttpHeaders fields = decoder.decode(frame.payload(), frame.payloadOffset(), frame.payloadLength());
        try {
            assertEquals(method, fields.getString(":method"));
            assertEquals("dictionary-value", fields.getString("x-shared"));
            if (target != null) {
                assertEquals(target, fields.getString(":path"));
            }
        } finally {
            fields.release();
        }
    }

    private void reject(VirtualPipe pipe, boolean opened, HttpObject message) throws Throwable {
        List<Http2Frame> frames = sendAndOutBound(pipe, message);
        try {
            Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
            assertNotNull(reset, "missing local request rejection");
            assertEquals(1, reset.streamId());
            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
            assertFalse(reset.isRemote());
            assertEquals(opened ? 1 : 0, frames.size());
            if (opened) {
                assertEquals(Http2FrameType.RST_STREAM, frames.get(0).type());
                assertEquals(Http2ErrorCode.PROTOCOL_ERROR, ByteBuffer.wrap(frames.get(0).payload()).getInt(frames.get(0).payloadOffset()));
            }
            assertFalse(pipe.channel().isClose());
        } finally {
            free(frames);
        }
    }

    private void close(VirtualPipe pipe) {
        pipe.channel().closeNow();
        free(pipe.channelInbound());
        free(pipe.channelOutbound());
    }
}
