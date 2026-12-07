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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

@ParameterizedClass(name = "server={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2EncoderExpectContinueTest extends Http2EncoderSemanticsTestSupport {
    public Http2EncoderExpectContinueTest(boolean server, boolean oneSlot) {
        super(server, oneSlot);
    }

    @Test
    public void emptyContinueRequestsAreRejectedBeforeHeadersWithoutClosingSiblings() throws Throwable {
        if (this.server) {
            return;
        }
        for (boolean length : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "POST");
                HttpObject message = full(ByteBuf.EMPTY);
                ((HttpHeaders) message).addHeader("expect", "extension=\"one,100-continue,two\", 100-Continue");
                if (length) {
                    ((HttpHeaders) message).addHeader("content-length", "0");
                }
                try {
                    reject(pipe, false, message);
                    assertHealthyNextStream(pipe);
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void zeroLengthContinueHeadersAreRejectedBeforeStreamCreation() throws Throwable {
        if (this.server) {
            return;
        }
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "POST");
            try {
                free(sendAndOutBound(pipe, start(), new DefaultHttpHeaders().addHeader("expect", "100-continue")));
                reject(pipe, false, new DefaultLastHttpHeaders().addHeader("content-length", "0"));
                assertHealthyNextStream(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void unknownLengthContinueCannotEndWithoutData() throws Throwable {
        if (this.server) {
            return;
        }
        for (boolean trailers : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "POST");
                try {
                    free(sendAndOutBound(pipe, start(), new DefaultLastHttpHeaders().addHeader("expect", "100-continue"), new DefaultHttpContent(ByteBuf.EMPTY).streamId(1)));
                    reject(pipe, true, trailers ? new DefaultTrailerHttpHeaders().addHeader("x-end", "done").streamId(1) : new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1));
                    assertHealthyNextStream(pipe);
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void expectedUploadsAndQuotedExtensionsKeepTheirMeaning() throws Throwable {
        if (this.server) {
            return;
        }
        for (String expectation : new String[] { "100-continue", "extension=\"one,100-continue,two\"", "extension=\"one\\\",100-continue,two\"", "100-continue=value" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "POST");
                try {
                    HttpObject request = full(StringUtils.equals(expectation, "100-continue") ? ascii("abc") : ByteBuf.EMPTY);
                    ((HttpHeaders) request).addHeader("expect", expectation);
                    List<Http2Frame> frames = sendAndOutBound(pipe, request);
                    try {
                        assertEquals(Http2FrameType.HEADERS, streamFrames(frames, 1).get(0).type());
                        assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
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
