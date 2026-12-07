/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2EncoderPartialContentTest extends Http2EncoderSemanticsTestSupport {
    public Http2EncoderPartialContentTest(boolean server, boolean oneSlot) {
        super(server, oneSlot);
    }

    @Test
    public void partialContentPreservesValidSingleRanges() throws Throwable {
        if (!this.server) {
            return;
        }

        for (String range : List.of("bytes 2-4/10", "ByTeS 2-4/*", "bytes 9223372036854775808-9223372036854775810/9223372036854775811", "exampleunit 1.2-4.3/25")) {
            assertPartialContent("application/octet-stream", range, "abc");
        }
        assertPartialContent(null, "bytes 0002-004/00010", "abc");
    }

    @Test
    public void partialContentRequiresAValidSatisfiedSingleRange() throws Throwable {
        if (!this.server) {
            return;
        }

        for (String range : new String[] { null, "", "bytes */10", "bytes 4-2/10", "bytes 2-4/4", "bytes 2-4", "bytes 9223372036854775808-9223372036854775810/9223372036854775810" }) {
            rejectPartialContent("application/octet-stream", range);
        }
    }

    @Test
    public void singlePartPartialContentPreservesExactSpansWithoutContentLength() throws Throwable {
        if (!this.server) {
            return;
        }

        assertPartialContent("application/octet-stream", "bytes 99999999999999999999-100000000000000000001/*", "abc", null);
    }

    @Test
    public void singlePartPartialContentRejectsContentLengthContradictionBeforeHeaders() throws Throwable {
        if (!this.server) {
            return;
        }

        for (String value : List.of("ab", "abcd")) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "GET");
                try {
                    ByteBuf body = ascii(value);
                    FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.PARTIAL_CONTENT, body);
                    response.addHeader("content-range", "bytes 2-4/10");
                    response.addHeader("content-length", Integer.toString(value.length()));
                    reject(pipe, false, response.streamId(1));
                    assertTrue(body.isFree());
                    assertPartialResetAndHealthySibling(pipe);
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void singlePartPartialContentRejectsStagedContentLengthContradictionBeforeHeaders() throws Throwable {
        if (!this.server) {
            return;
        }

        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "GET");
            try {
                HttpHeaders fields = new DefaultLastHttpHeaders().addHeader("content-range", "bytes 2-4/10").addHeader("content-length", "2");
                reject(pipe, false, new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.PARTIAL_CONTENT).streamId(1), fields.streamId(1));
                assertPartialResetAndHealthySibling(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void singlePartPartialContentKeepsTrailersWithoutAnExtraRangeLengthCheck() throws Throwable {
        if (!this.server) {
            return;
        }

        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "GET");
            try {
                sendPartialContentPrefix(pipe);
                List<Http2Frame> output = sendAndOutBound(pipe, new DefaultTrailerHttpHeaders().addHeader("x-end", "done").streamId(1), new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1));
                try {
                    List<Http2Frame> frames = streamFrames(output, 1);
                    assertEquals(1, frames.size());
                    assertEquals(Http2FrameType.HEADERS, frames.get(0).type());
                    assertTrue(Http2Flags.endStream(frames.get(0).flags()));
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

    private void sendPartialContentPrefix(VirtualPipe pipe) throws Throwable {
        HttpHeaders headers = new DefaultLastHttpHeaders().addHeader("content-range", "bytes 2-4/10");
        List<Http2Frame> output = sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.PARTIAL_CONTENT).streamId(1), headers.streamId(1), new DefaultHttpContent(ascii("ab")).streamId(1));
        try {
            List<Http2Frame> frames = streamFrames(output, 1);
            assertEquals(2, frames.size());
            assertEquals(Http2FrameType.HEADERS, frames.get(0).type());
            assertFalse(Http2Flags.endStream(frames.get(0).flags()));
            assertEquals(Http2FrameType.DATA, frames.get(1).type());
            assertEquals(2, frames.get(1).payloadLength());
            assertFalse(Http2Flags.endStream(frames.get(1).flags()));
        } finally {
            free(output);
        }
    }
}
