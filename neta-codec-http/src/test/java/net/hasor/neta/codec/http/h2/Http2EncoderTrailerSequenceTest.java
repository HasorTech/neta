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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

@ParameterizedClass(name = "server={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2EncoderTrailerSequenceTest extends Http2EncoderSemanticsTestSupport {
    public Http2EncoderTrailerSequenceTest(boolean server, boolean oneSlot) {
        super(server, oneSlot);
    }

    @Test
    public void fullTrailersAreValidatedBeforeAnyMessageBytes() throws Throwable {
        for (String name : new String[] { ":path", "content-length", "te", "bad name" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "POST");
                HttpObject message = full(ascii("abc"));
                TrailerHttpHeaders trailers = this.server ? ((FullHttpResponse) message).trailingHeaders() : ((FullHttpRequest) message).trailingHeaders();
                trailers.addHeader(name, "3");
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
    public void trailersVerifyAccumulatedLengthAndPermitOneEmptyTerminalMarker() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "POST");
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            headers.addHeader("content-length", "3");
            DefaultTrailerHttpHeaders trailers = new DefaultTrailerHttpHeaders();
            trailers.addHeader("x-end", "yes");
            try {
                List<Http2Frame> frames = sendAndOutBound(pipe, start(), headers, new DefaultHttpContent(ascii("ab")), new DefaultHttpContent(ascii("c")), trailers, new DefaultLastHttpContent(ByteBuf.EMPTY));
                try {
                    assertEquals(1, frames.stream().filter(f -> f.streamId() == 1 && Http2Flags.endStream(f.flags())).count());
                    assertEquals(Http2FrameType.HEADERS, frames.get(frames.size() - 1).type());
                    assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                } finally {
                    free(frames);
                }
                reject(pipe, true, new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1));
            } finally {
                close(pipe);
            }
        });
    }
}
