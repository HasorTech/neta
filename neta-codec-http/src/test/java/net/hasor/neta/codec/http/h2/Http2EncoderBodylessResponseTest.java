/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2EncoderBodylessResponseTest extends Http2EncoderSemanticsTestSupport {
    public Http2EncoderBodylessResponseTest(boolean server, boolean oneSlot) {
        super(server, oneSlot);
    }

    @Test
    public void informationalResponsesDoNotCloseStreamInFullOrStagedForm() throws Throwable {
        if (!this.server) {
            return;
        }
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "POST");
            try {
                List<Http2Frame> frames = sendAndOutBound(pipe, new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(103)).streamId(1), new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.CONTINUE).streamId(1), new DefaultLastHttpHeaders().streamId(1), new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1), full(ascii("abc")));
                try {
                    List<Http2Frame> messages = streamFrames(frames, 1);
                    assertEquals(4, messages.size());
                    HpackDecoder decoder = new HpackDecoder(4096, 65536);
                    for (int i = 0; i < 3; i++) {
                        Http2Frame frame = messages.get(i);
                        assertEquals(Http2FrameType.HEADERS, frame.type());
                        assertFalse(Http2Flags.endStream(frame.flags()));
                        HttpHeaders fields = decoder.decode(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                        try {
                            assertEquals(new String[] { "103", "100", "200" }[i], fields.getString(":status"));
                        } finally {
                            fields.release();
                        }
                    }

                    assertTrue(Http2Flags.endStream(messages.get(3).flags()));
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
    public void bodylessResponsesRejectContentAndProhibitedLengthMetadata() throws Throwable {
        if (!this.server) {
            return;
        }
        for (int status : new int[] { 100, 101, 103, 204, 304, 600 }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "GET");
                try {
                    reject(pipe, false, new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(status), ascii("x")).streamId(1));
                } finally {
                    close(pipe);
                }
            });
            if (status != 304) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta, "GET");
                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(status));
                    response.streamId(1);
                    response.addHeader("content-length", "0");
                    try {
                        reject(pipe, false, response);
                    } finally {
                        close(pipe);
                    }
                });
            }
        }
    }

    @Test
    public void resetContentCannotHaveNonzeroLength() throws Throwable {
        if (!this.server) {
            return;
        }
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "GET");
            DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(205));
            response.streamId(1);
            response.addHeader("content-length", "1");
            try {
                reject(pipe, false, response);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void emptyContentResponsesCanEndWithTrailers() throws Throwable {
        if (!this.server) {
            return;
        }
        for (String method : new String[] { "GET", "HEAD" }) {
            for (int status : new int[] { 200, 205 }) {
                for (boolean staged : new boolean[] { false, true }) {
                    for (boolean length : new boolean[] { false, true }) {
                        autoCloseNeta(neta -> {
                            VirtualPipe pipe = open(neta, method);
                            DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(status));
                            response.streamId(1);
                            if (length) {
                                response.addHeader("content-length", StringUtils.equals("HEAD", method) && status == 200 ? "17" : "0");
                            }
                            response.trailingHeaders().addHeader("x-end", "done");
                            try {
                                List<Http2Frame> frames;
                                if (staged) {
                                    DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                                    if (length) {
                                        headers.addHeader("content-length", response.getString("content-length"));
                                    }
                                    frames = sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(status)).streamId(1), headers, new DefaultTrailerHttpHeaders().addHeader("x-end", "done"), new DefaultLastHttpContent(ByteBuf.EMPTY));
                                    response.release();
                                } else {
                                    frames = sendAndOutBound(pipe, response);
                                }
                                try {
                                    assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                                    List<Http2Frame> messages = streamFrames(frames, 1);
                                    assertEquals(2, messages.size());
                                    assertEquals(Http2FrameType.HEADERS, messages.get(0).type());
                                    assertFalse(Http2Flags.endStream(messages.get(0).flags()));
                                    assertEquals(Http2FrameType.HEADERS, messages.get(1).type());
                                    assertTrue(Http2Flags.endStream(messages.get(1).flags()));
                                    HpackDecoder decoder = new HpackDecoder(4096, 65536);
                                    for (int i = 0; i < messages.size(); i++) {
                                        Http2Frame frame = messages.get(i);
                                        HttpHeaders fields = decoder.decode(frame.payload(), frame.payloadOffset(), frame.payloadLength());

                                        try {
                                            assertEquals(i == 0 ? null : "done", fields.getString("x-end"));
                                        } finally {
                                            fields.release();
                                        }
                                    }
                                } finally {
                                    free(frames);
                                }
                                assertHealthyNextStream(pipe);
                            } finally {
                                close(pipe);
                            }
                        });
                    }
                }
            }
        }
    }

    @Test
    public void headerTerminatedResponsesStillRejectTrailers() throws Throwable {
        if (!this.server) {
            return;
        }
        for (String method : new String[] { "GET", "HEAD" }) {
            for (int status : new int[] { 103, 204, 304 }) {
                for (boolean staged : new boolean[] { false, true }) {
                    autoCloseNeta(neta -> {
                        VirtualPipe pipe = open(neta, method);
                        try {
                            if (staged) {
                                free(sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(status)).streamId(1), new DefaultLastHttpHeaders()));
                                reject(pipe, true, new DefaultTrailerHttpHeaders().addHeader("x-end", "done").streamId(1));
                            } else {
                                DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(status));
                                response.streamId(1);
                                response.trailingHeaders().addHeader("x-end", "done");
                                reject(pipe, false, response);
                            }
                            assertHealthyNextStream(pipe);
                        } finally {
                            close(pipe);
                        }
                    });
                }
            }
        }
    }

    @Test
    public void trailerCapableBodylessResponsesStillRejectContent() throws Throwable {
        if (!this.server) {
            return;
        }
        for (String method : new String[] { "GET", "HEAD" }) {
            for (int status : new int[] { 200, 205 }) {
                if (StringUtils.equals(method, "GET") && status == 200) {
                    continue;
                }
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta, method);
                    ByteBuf body = ascii("x");
                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(status), body);
                    response.streamId(1);
                    response.trailingHeaders().addHeader("x-end", "done");
                    try {
                        reject(pipe, false, response);
                        assertEquals(0, body.refCnt());
                        assertHealthyNextStream(pipe);
                    } finally {
                        close(pipe);
                    }
                });
            }
        }
    }

    @Test
    public void informationalResponseRetainsImplicitResponseCorrelation() throws Throwable {
        if (!this.server) {
            return;
        }
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "GET");
            try {
                List<Http2Frame> frames = sendAndOutBound(pipe, new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.CONTINUE), new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK), new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK));
                try {
                    assertEquals(2, streamFrames(frames, 1).size());
                    assertFalse(Http2Flags.endStream(streamFrames(frames, 1).get(0).flags()));
                    assertTrue(Http2Flags.endStream(streamFrames(frames, 1).get(1).flags()));
                    assertEquals(1, streamFrames(frames, 3).size());
                } finally {
                    free(frames);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void headAnd304KeepRepresentationLengthWithoutData() throws Throwable {
        if (!this.server) {
            return;
        }
        for (int status : new int[] { 200, 304 }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, status == 200 ? "HEAD" : "GET");
                DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(status));
                response.streamId(1);
                response.addHeader("content-length", "123");
                try {
                    List<Http2Frame> frames = sendAndOutBound(pipe, response);
                    try {
                        List<Http2Frame> messages = streamFrames(frames, 1);
                        assertEquals(1, messages.size());
                        assertTrue(Http2Flags.endStream(messages.get(0).flags()));
                        HttpHeaders fields = decodeHeaderBlock(messages.get(0));
                        try {
                            assertEquals("123", fields.getString("content-length"));
                        } finally {
                            fields.release();
                        }
                    } finally {
                        free(frames);
                    }
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void translatedHeadAnd304DiscardTransferCodingMetadataWithoutContent() throws Throwable {
        if (!this.server) {
            return;
        }

        for (HttpStatus status : List.of(HttpStatus.OK, HttpStatus.NOT_MODIFIED)) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, status == HttpStatus.OK ? "HEAD" : "GET");
                DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status);
                response.streamId(1);
                response.addHeader("transfer-encoding", "gzip, chunked");
                try {
                    List<Http2Frame> frames = sendAndOutBound(pipe, response);
                    try {
                        List<Http2Frame> messages = streamFrames(frames, 1);
                        assertEquals(1, messages.size());
                        Http2Frame frame = messages.get(0);
                        assertEquals(Http2FrameType.HEADERS, frame.type());
                        assertTrue(Http2Flags.endStream(frame.flags()));
                        HttpHeaders fields = decodeHeaderBlock(frame);
                        try {
                            assertEquals(status.codeAsString(), fields.getString(":status"));
                            assertNull(fields.getString("transfer-encoding"));
                            assertNull(fields.getString("content-length"));
                        } finally {
                            fields.release();
                        }
                    } finally {
                        free(frames);
                    }
                } finally {
                    close(pipe);
                }
            });
        }
    }
}
