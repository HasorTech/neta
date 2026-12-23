/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.GZIPOutputStream;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2EncoderMultipartRangeTest extends Http2EncoderSemanticsTestSupport {
    public Http2EncoderMultipartRangeTest(boolean server, boolean oneSlot) {
        super(server, oneSlot);
    }

    private static final String MULTIPART_TYPE = "multipart/byteranges; boundary=segments";

    private static final String MULTIPART_END = "--segments--\r\n";

    @Test
    public void multipartPartialContentPreservesAQuotedBoundaryWithoutAnOuterRange() throws Throwable {
        if (!this.server) {
            return;
        }

        String body = "--a:b\r\nContent-Range: bytes 0-0/3\r\n\r\na\r\n--a:b\r\nContent-Range: bytes 2-2/3\r\n\r\nc\r\n--a:b--\r\n";
        assertPartialContent("MuLtIpArT/BYTERANGES; BOUNDARY=\"a:b\"", null, body);
    }

    @Test
    public void multipartPartialContentRequiresABoundaryAndForbidsAnOuterRange() throws Throwable {
        if (!this.server) {
            return;
        }

        rejectPartialContent("multipart/byteranges", null);
        rejectPartialContent("multipart/byteranges; boundary=\"\"", null);
        rejectPartialContent("multipart/byteranges; boundary=\"part@1\"", null);
        rejectPartialContent("multipart/byteranges; boundary=a; BOUNDARY=b", null);
        rejectPartialContent("multipart/byteranges; boundary=a", "bytes 2-4/10");
    }

    @Test
    public void multipartPartialContentAcrossObjectBoundariesPreservesBytesAndTrailers() throws Throwable {
        if (!this.server) {
            return;
        }

        String data = "abc\r\n--segmentX!";
        String multipart = "preamble\r\n" + multipartPart("bytes 0-2/40", "a\r\n") + multipartPart("bytes 10-" + (9 + data.length()) + "/40", data) + MULTIPART_END + "epilogue";
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "GET");
            try {
                sendMultipartStart(pipe);
                List<HttpObject> chunks = new ArrayList<>();
                for (int offset = 0; offset < multipart.length(); offset++) {
                    chunks.add(new DefaultHttpContent(ascii(multipart.substring(offset, offset + 1))).streamId(1));
                }

                chunks.add(new DefaultTrailerHttpHeaders().addHeader("x-end", "done").streamId(1));
                chunks.add(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1));
                List<Http2Frame> output = sendAndOutBound(pipe, (Object[]) chunks.toArray(HttpObject[]::new));
                try {
                    List<Http2Frame> frames = streamFrames(output, 1);
                    assertEquals(multipart, partialData(frames));
                    assertEquals(1, frames.stream().filter(frame -> Http2Flags.endStream(frame.flags())).count());
                    Http2Frame trailers = frames.get(frames.size() - 1);
                    assertEquals(Http2FrameType.HEADERS, trailers.type());
                    assertTrue(Http2Flags.endStream(trailers.flags()));
                    assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                } finally {
                    free(output);
                }
                assertHealthyNextStream(pipe);
            } finally {
                close(pipe);
            }
        });
        assertPartialContent(MULTIPART_TYPE, null, multipartPart("exampleunit 1.2-4.3/25", "opaque") + MULTIPART_END);
    }

    @Test
    public void multipartPartialContentFlowResumptionDoesNotReparseAnObject() throws Throwable {
        if (!this.server) {
            return;
        }

        String multipart = multipartPart("bytes 0-2/12", "abc") + MULTIPART_END;
        int initialCredit = 3;
        for (boolean staged : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "GET");
                try {
                    byte[] settings = ByteBuffer.allocate(6).putShort((short) Http2Settings.SETTINGS_INITIAL_WINDOW_SIZE).putInt(initialCredit).array();
                    free(receiveAndOutBound(pipe, Http2Frame.settings(0, settings)));
                    if (staged) {
                        sendMultipartStart(pipe);
                    }

                    ByteBuf body = ascii(multipart);
                    HttpObject message = staged ? new DefaultLastHttpContent(body).streamId(1) : fullMultipart(body);
                    List<Http2Frame> first = sendAndOutBound(pipe, message);
                    try {
                        List<Http2Frame> frames = streamFrames(first, 1);
                        assertEquals(multipart.substring(0, initialCredit), partialData(frames));
                        assertFalse(frames.stream().anyMatch(frame -> Http2Flags.endStream(frame.flags())));
                        assertFalse(body.isFree());
                    } finally {
                        free(first);
                    }

                    byte[] credit = ByteBuffer.allocate(4).putInt(multipart.length() - initialCredit).array();
                    List<Http2Frame> rest = receiveAndOutBound(pipe, Http2Frame.windowUpdate(1, credit));
                    try {
                        List<Http2Frame> frames = streamFrames(rest, 1);
                        assertEquals(multipart.substring(initialCredit), partialData(frames));
                        assertTrue(Http2Flags.endStream(frames.get(frames.size() - 1).flags()));
                        assertTrue(body.isFree());
                        assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                    } finally {
                        free(rest);
                    }
                    assertHealthyNextStream(pipe);
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void codedMultipartPartialContentForwardsPayloadWithoutDecoding() throws Throwable {
        if (!this.server) {
            return;
        }

        for (String coding : List.of("gZiP", "X-GzIp", "DeFlAtE")) {
            boolean gzip = !StringUtils.equalsIgnoreCase("deflate", coding);
            assertCodedMultipart(compress(mimeBytes("abc"), gzip), coding);
            for (String wrongLength : List.of("ab", "abcd")) {
                assertCodedMultipart(compress(mimeBytes(wrongLength), gzip), coding);
            }
        }
    }

    @Test
    public void stackedMultipartPartialContentPreservesCodingOrderAndBytes() throws Throwable {
        if (!this.server) {
            return;
        }

        byte[] mime = mimeBytes("abc");
        byte[] gzipThenDeflate = compress(compress(mime, true), false);
        byte[] deflateThenGzip = compress(compress(mime, false), true);
        assertCodedMultipart(gzipThenDeflate, "gzip, deflate");
        assertCodedMultipart(deflateThenGzip, "deflate", "gzip");
    }

    @Test
    public void stagedCodedMultipartPartialContentResumesBeforeTrailers() throws Throwable {
        if (!this.server) {
            return;
        }

        byte[] encoded = compress(mimeBytes("abc"), true);
        int initialCredit = 3;
        int firstChunkSize = 12;
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "GET");
            try {
                byte[] settings = ByteBuffer.allocate(6).putShort((short) Http2Settings.SETTINGS_INITIAL_WINDOW_SIZE).putInt(initialCredit).array();
                free(receiveAndOutBound(pipe, Http2Frame.settings(0, settings)));
                sendMultipartStart(pipe, "x-gzip");

                ByteBuf firstChunk = ByteBuf.wrap(Arrays.copyOf(encoded, firstChunkSize));
                List<Http2Frame> output = sendAndOutBound(pipe, new DefaultHttpContent(firstChunk).streamId(1));
                try {
                    List<Http2Frame> frames = streamFrames(output, 1);
                    assertArrayEquals(Arrays.copyOf(encoded, initialCredit), frameData(frames));
                    assertFalse(frames.stream().anyMatch(frame -> Http2Flags.endStream(frame.flags())));
                    assertFalse(firstChunk.isFree());
                } finally {
                    free(output);
                }

                byte[] credit = ByteBuffer.allocate(4).putInt(encoded.length - initialCredit).array();
                pipe.channel().receiveData(Http2Frame.windowUpdate(1, credit));
                assertTrue(waitUntil(() -> {
                    return pipe.channelOutbound().stream().anyMatch(item -> {
                        return item instanceof Http2Frame frame && frame.streamId() == 1 && frame.type() == Http2FrameType.DATA;
                    });
                }, 1000));
                output = receiveAndOutBound(pipe);
                try {
                    List<Http2Frame> frames = streamFrames(output, 1);
                    assertArrayEquals(Arrays.copyOfRange(encoded, initialCredit, firstChunkSize), frameData(frames));
                    assertFalse(frames.stream().anyMatch(frame -> Http2Flags.endStream(frame.flags())));
                    assertTrue(firstChunk.isFree());
                } finally {
                    free(output);
                }

                List<HttpObject> chunks = new ArrayList<>();
                for (int offset = firstChunkSize; offset < encoded.length; offset++) {
                    chunks.add(new DefaultHttpContent(ByteBuf.wrap(new byte[] { encoded[offset] })).streamId(1));
                }
                chunks.add(new DefaultTrailerHttpHeaders().addHeader("x-end", "done").streamId(1));
                chunks.add(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1));
                output = sendAndOutBound(pipe, (Object[]) chunks.toArray(HttpObject[]::new));
                try {
                    List<Http2Frame> frames = streamFrames(output, 1);
                    assertArrayEquals(Arrays.copyOfRange(encoded, firstChunkSize, encoded.length), frameData(frames));
                    assertEquals(1, frames.stream().filter(frame -> Http2Flags.endStream(frame.flags())).count());
                    Http2Frame trailers = frames.get(frames.size() - 1);
                    assertEquals(Http2FrameType.HEADERS, trailers.type());
                    assertTrue(Http2Flags.endStream(trailers.flags()));
                    assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                } finally {
                    free(output);
                }
                assertHealthyNextStream(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void unknownMultipartContentCodingCanBeForwardedUnchanged() throws Throwable {
        if (!this.server) {
            return;
        }

        byte[] opaque = new byte[] { 0, 1, (byte) 255 };
        assertCodedMultipart(opaque, "example-coding");
        assertCodedMultipart(compress(opaque, true), "example-coding, gzip");
    }

    @Test
    public void translatedMultipartPartialContentRejectsResidualTransferCoding() throws Throwable {
        if (!this.server) {
            return;
        }

        String multipart = multipartPart("bytes 0-2/12", "abc") + MULTIPART_END;
        byte[] compressed = compress(multipart.getBytes(StandardCharsets.US_ASCII), true);

        for (boolean staged : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "GET");
                try {
                    ByteBuf body = ascii(multipart);
                    List<Http2Frame> output = sendAndOutBound(pipe, (Object[]) http1Multipart(staged, "ChUnKeD", body));
                    try {
                        List<Http2Frame> frames = streamFrames(output, 1);
                        assertEquals(Http2FrameType.HEADERS, frames.get(0).type());
                        HttpHeaders translated = decodeHeaderBlock(frames.get(0));
                        try {
                            assertEquals("206", translated.getString(":status"));
                            assertNull(translated.getString("transfer-encoding"));
                        } finally {
                            translated.release();
                        }

                        assertEquals(multipart, partialData(frames));
                        assertTrue(Http2Flags.endStream(frames.get(frames.size() - 1).flags()));
                        assertTrue(body.isFree());
                        assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                    } finally {
                        free(output);
                    }
                    assertHealthyNextStream(pipe);
                } finally {
                    close(pipe);
                }
            });

            for (String transferCoding : List.of("gzip", "gZiP, chunked")) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta, "GET");
                    try {
                        ByteBuf body = staged ? null : ByteBuf.wrap(compressed);
                        reject(pipe, false, http1Multipart(staged, transferCoding, body));
                        if (!staged) {
                            assertTrue(body.isFree());
                        }
                        assertPartialResetAndHealthySibling(pipe);
                    } finally {
                        close(pipe);
                    }
                });
            }
        }
    }

    private static HttpObject[] http1Multipart(boolean staged, String transferCoding, ByteBuf body) {
        if (!staged) {
            FullHttpResponse full = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.PARTIAL_CONTENT, body);
            full.addHeader("content-type", MULTIPART_TYPE).addHeader("transfer-encoding", transferCoding);
            return new HttpObject[] { full.streamId(1) };
        }

        HttpObject start = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.PARTIAL_CONTENT).streamId(1);
        HttpObject fields = new DefaultLastHttpHeaders().addHeader("content-type", MULTIPART_TYPE).addHeader("transfer-encoding", transferCoding).streamId(1);
        if (body == null) {
            return new HttpObject[] { start, fields };
        }
        return new HttpObject[] { start, fields, new DefaultLastHttpContent(body).streamId(1) };
    }

    private void assertCodedMultipart(byte[] encoded, String... codings) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "GET");
            try {
                ByteBuf body = ByteBuf.wrap(encoded);
                List<Http2Frame> output = sendAndOutBound(pipe, fullMultipart(body, codings));
                try {
                    List<Http2Frame> frames = streamFrames(output, 1);
                    assertEquals(Http2FrameType.HEADERS, frames.get(0).type());
                    HttpHeaders headers = decodeHeaderBlock(frames.get(0));
                    try {
                        assertEquals("206", headers.getString(":status"));
                        assertEquals(List.of(codings), headers.getValues("content-encoding"));
                        assertEquals(Integer.toString(encoded.length), headers.getString("content-length"));
                    } finally {
                        headers.release();
                    }

                    assertArrayEquals(encoded, frameData(frames));
                    assertTrue(Http2Flags.endStream(frames.get(frames.size() - 1).flags()));
                    assertTrue(body.isFree());
                    assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                } finally {
                    free(output);
                }
                assertHealthyNextStream(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    private void sendMultipartStart(VirtualPipe pipe, String... codings) throws Throwable {
        HttpHeaders fields = new DefaultLastHttpHeaders().addHeader("content-type", MULTIPART_TYPE);
        for (String coding : codings) {
            fields.addHeader("content-encoding", coding);
        }
        free(sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.PARTIAL_CONTENT).streamId(1), fields.streamId(1)));
    }

    private static HttpObject fullMultipart(ByteBuf body, String... codings) {
        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.PARTIAL_CONTENT, body);
        response.addHeader("content-type", MULTIPART_TYPE).addHeader("content-length", Integer.toString(body.readableBytes()));
        for (String coding : codings) {
            response.addHeader("content-encoding", coding);
        }
        return response.streamId(1);
    }

    private static String multipartPart(String contentRange, String body) {
        String headers = contentRange == null ? "" : "Content-Range: " + contentRange + "\r\n";
        return "--segments\r\nContent-Type: text/plain\r\n" + headers + "\r\n" + body + "\r\n";
    }

    private static byte[] mimeBytes(String body) {
        return (multipartPart("bytes 0-2/12", body) + MULTIPART_END).getBytes(StandardCharsets.US_ASCII);
    }

    private static byte[] compress(byte[] content, boolean gzip) throws IOException {
        ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        try (OutputStream output = gzip ? new GZIPOutputStream(compressed) : new DeflaterOutputStream(compressed)) {
            output.write(content);
        }
        return compressed.toByteArray();
    }

    private static String partialData(List<Http2Frame> frames) {
        return new String(frameData(frames), StandardCharsets.US_ASCII);
    }

    private static byte[] frameData(List<Http2Frame> frames) {
        ByteArrayOutputStream data = new ByteArrayOutputStream();
        for (Http2Frame frame : frames) {
            if (frame.type() == Http2FrameType.DATA) {
                data.write(frame.payload(), frame.payloadOffset(), frame.payloadLength());
            }
        }
        return data.toByteArray();
    }
}
