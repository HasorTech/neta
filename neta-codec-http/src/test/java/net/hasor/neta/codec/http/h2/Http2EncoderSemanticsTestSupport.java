/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import static org.junit.jupiter.api.Assertions.*;

abstract class Http2EncoderSemanticsTestSupport extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { false, true }, new Object[] { true, false }, new Object[] { true, true });
    }

    final boolean server;

    private final boolean oneSlot;

    Http2EncoderSemanticsTestSupport(boolean server, boolean oneSlot) {
        this.server = server;
        this.oneSlot = oneSlot;
    }

    void assertPartialResetAndHealthySibling(VirtualPipe pipe) throws Throwable {
        Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
        assertEquals(1L, reset.streamId());
        assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
        assertFalse(reset.isRemote());
        assertHealthyNextStream(pipe);
    }

    void assertPartialContent(String contentType, String range, String body) throws Throwable {
        assertPartialContent(contentType, range, body, Integer.toString(body.length()));
    }

    void assertPartialContent(String contentType, String range, String body, String contentLength) throws Throwable {
        for (boolean staged : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "GET");
                try {
                    List<Http2Frame> output;
                    if (staged) {
                        HttpHeaders first = new DefaultHttpHeaders();
                        if (contentType != null) {
                            first.addHeader("content-type", contentType);
                        }
                        if (contentLength != null) {
                            first.addHeader("content-length", contentLength);
                        }
                        LastHttpHeaders last = new DefaultLastHttpHeaders();
                        if (range != null) {
                            last.addHeader("content-range", range);
                        }
                        output = sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.PARTIAL_CONTENT).streamId(1), first.streamId(1), last.streamId(1), new DefaultLastHttpContent(ascii(body)).streamId(1));
                    } else {
                        FullHttpResponse full = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.PARTIAL_CONTENT, ascii(body));
                        if (contentType != null) {
                            full.addHeader("content-type", contentType);
                        }
                        if (contentLength != null) {
                            full.addHeader("content-length", contentLength);
                        }
                        if (range != null) {
                            full.addHeader("content-range", range);
                        }
                        output = sendAndOutBound(pipe, full.streamId(1));
                    }

                    try {
                        assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                        assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                        List<Http2Frame> frames = streamFrames(output, 1);
                        assertEquals(2, frames.size());
                        assertEquals(Http2FrameType.HEADERS, frames.get(0).type());
                        assertFalse(Http2Flags.endStream(frames.get(0).flags()));
                        HttpHeaders fields = decodeHeaderBlock(frames.get(0));
                        try {
                            assertEquals("206", fields.getString(":status"));
                            assertEquals(contentType, fields.getString("content-type"));
                            assertEquals(range, fields.getString("content-range"));
                            assertEquals(contentLength, fields.getString("content-length"));
                        } finally {
                            fields.release();
                        }

                        Http2Frame data = frames.get(1);
                        assertEquals(Http2FrameType.DATA, data.type());
                        assertTrue(Http2Flags.endStream(data.flags()));
                        assertEquals(body, new String(data.payload(), data.payloadOffset(), data.payloadLength(), StandardCharsets.US_ASCII));
                    } finally {
                        free(output);
                    }
                } finally {
                    close(pipe);
                }
            });
        }
    }

    void rejectPartialContent(String contentType, String range) throws Throwable {
        for (boolean staged : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "GET");
                try {
                    if (staged) {
                        HttpHeaders first = new DefaultHttpHeaders().addHeader("content-type", contentType).addHeader("content-length", "3");
                        LastHttpHeaders last = new DefaultLastHttpHeaders();
                        if (range != null) {
                            last.addHeader("content-range", range);
                        }
                        reject(pipe, false, new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.PARTIAL_CONTENT).streamId(1), first.streamId(1), last.streamId(1));
                    } else {
                        ByteBuf body = ascii("abc");
                        FullHttpResponse full = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.PARTIAL_CONTENT, body);
                        full.addHeader("content-type", contentType).addHeader("content-length", "3");
                        if (range != null) {
                            full.addHeader("content-range", range);
                        }
                        reject(pipe, false, full.streamId(1));
                        assertTrue(body.isFree());
                    }
                    Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                    assertEquals(1L, reset.streamId());
                    assertEquals(Http2ErrorCode.PROTOCOL_ERROR, reset.errorCode());
                    assertFalse(reset.isRemote());
                    assertHealthyNextStream(pipe);
                } finally {
                    close(pipe);
                }
            });
        }
    }

    HttpObject full(ByteBuf content) {
        HttpObject message = this.server ? new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, content) : new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/", content).scheme("https");
        return message.streamId(1);
    }

    HttpObject start() {
        return (this.server ? new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK) : new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/").scheme("https")).streamId(1);
    }

    VirtualPipe open(NetManager neta, String method) throws Throwable {
        VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
            if (this.oneSlot) {
                ProtoConfig config = new ProtoConfig();
                config.setSndSlotSize(1);
                ctx.addLastEncoder("bounded", config, (context, src, dst) -> {
                    while (src.hasMore() && dst.hasSlot()) {
                        dst.offerMessage(src.takeMessage());
                    }
                    return ProtoStatus.Next;
                });
            }
            ctx.addLast("h2", new Http2ObjectDuplex(this.server));
        }, this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
        free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
        if (this.server) {
            HpackEncoder encoder = new HpackEncoder(4096);
            for (int stream : new int[] { 1, 3 }) {
                HttpHeaders fields = headers(":method", method, ":scheme", "https", ":path", "/", ":authority", "example.test");
                try {
                    free(receiveAndIntBound(pipe, Http2Frame.headers(stream, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, encoder.encode(fields))));
                } finally {
                    fields.release();
                }
            }
            free(receiveAndOutBound(pipe));
        }
        return pipe;
    }

    void reject(VirtualPipe pipe, boolean alreadyOpen, HttpObject... messages) throws Throwable {
        List<Http2Frame> frames = sendAndOutBound(pipe, (Object[]) messages);
        try {
            assertNotNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class), "missing local protocol rejection");
            for (Http2Frame frame : streamFrames(frames, 1)) {
                assertEquals(Http2FrameType.RST_STREAM, frame.type(), "invalid input must not reach the wire");
            }
            if (!this.server && !alreadyOpen) {
                assertTrue(streamFrames(frames, 1).isEmpty(), "RST_STREAM on an idle stream is illegal");
            }
            assertFalse(pipe.channel().isClose());
        } finally {
            free(frames);
        }
    }

    void assertHealthyNextStream(VirtualPipe pipe) throws Throwable {
        HttpObject healthy = full(ByteBuf.EMPTY).streamId(3);
        List<Http2Frame> frames = sendAndOutBound(pipe, healthy);

        try {
            assertEquals(1, streamFrames(frames, 3).size());
            assertEquals(Http2FrameType.HEADERS, streamFrames(frames, 3).get(0).type());
            assertFalse(pipe.channel().isClose());
        } finally {
            free(frames);
        }
    }

    static List<Http2Frame> streamFrames(List<Http2Frame> frames, int stream) {
        return frames.stream().filter(frame -> frame.streamId() == stream).collect(Collectors.toList());
    }

    void close(VirtualPipe pipe) {
        pipe.channel().closeNow();
        free(pipe.channelInbound());
        free(pipe.channelOutbound());
    }
}
