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
public class Http2EncoderMessageSequenceTest extends Http2EncoderSemanticsTestSupport {
    public Http2EncoderMessageSequenceTest(boolean server, boolean oneSlot) {
        super(server, oneSlot);
    }

    @Test
    public void stagedHeadersAreCombinedUntilLastHeaders() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "POST");
            DefaultHttpHeaders first = new DefaultHttpHeaders();
            first.addHeader("x-first", "one");
            DefaultLastHttpHeaders last = new DefaultLastHttpHeaders();
            last.addHeader("x-second", "two");
            last.addHeader("content-length", "3, 3");
            try {
                List<Http2Frame> partial = sendAndOutBound(pipe, start(), first);
                try {
                    assertEquals(0, streamFrames(partial, 1).size());
                } finally {
                    free(partial);
                }
                List<Http2Frame> output = sendAndOutBound(pipe, last, new DefaultLastHttpContent(ascii("abc")));
                try {
                    List<Http2Frame> frames = streamFrames(output, 1);
                    assertEquals(2, frames.size());
                    HttpHeaders fields = decodeHeaderBlock(frames.get(0));
                    try {
                        assertEquals("one", fields.getString("x-first"));
                        assertEquals("two", fields.getString("x-second"));
                        assertEquals("3", fields.getString("content-length"));
                    } finally {
                        fields.release();
                    }

                    assertTrue(Http2Flags.endStream(frames.get(1).flags()));
                    assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                } finally {
                    free(output);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void bodyBeforeInitialHeadersIsRejected() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "POST");
            try {
                reject(pipe, false, new DefaultLastHttpContent(ascii("orphan")).streamId(1));
                assertHealthyNextStream(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void secondFinalMessageOnSameStreamIsRejected() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "POST");
            try {
                free(sendAndOutBound(pipe, full(ByteBuf.EMPTY)));
                reject(pipe, true, full(ByteBuf.EMPTY));
                assertHealthyNextStream(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void automaticIdsAdvancePastExplicitRequests() throws Throwable {
        if (this.server) {
            return;
        }
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "POST");
            try {
                free(sendAndOutBound(pipe, full(ByteBuf.EMPTY)));
                List<Http2Frame> frames = sendAndOutBound(pipe, new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/next").scheme("https"));
                try {
                    assertEquals(1, streamFrames(frames, 3).size());
                    assertEquals(Http2FrameType.HEADERS, streamFrames(frames, 3).get(0).type());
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
    public void locallyRejectedStreamCannotBeReopenedOrEmitIdleReset() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "POST");
            try {
                HttpObject bad = full(ByteBuf.EMPTY);
                ((HttpHeaders) bad).addHeader("content-length", "1");
                reject(pipe, false, bad);
                pipe.channelEvents().clear();
                reject(pipe, false, full(ByteBuf.EMPTY));
                assertHealthyNextStream(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void localDataWithoutInitialHeadersIsRejectedBeforePublication() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "POST");
            try {
                ByteBuf body = ascii("before headers");
                reject(pipe, false, new DefaultLastHttpContent(body).streamId(1));
                assertEquals(0, body.refCnt());
                assertHealthyNextStream(pipe);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void wrongRoleAndNewStartDuringBodyAreRejected() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "POST");
            try {
                HttpObject wrong = this.server ? new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/").scheme("https") : new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
                reject(pipe, false, wrong.streamId(1));
            } finally {
                close(pipe);
            }
        });
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "POST");
            try {
                free(sendAndOutBound(pipe, start(), new DefaultLastHttpHeaders()));
                reject(pipe, true, start());
            } finally {
                close(pipe);
            }
        });
    }
}
