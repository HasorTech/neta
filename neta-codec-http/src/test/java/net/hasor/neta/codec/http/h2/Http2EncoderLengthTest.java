/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteBuffer;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2EncoderLengthTest extends Http2EncoderSemanticsTestSupport {
    public Http2EncoderLengthTest(boolean server, boolean oneSlot) {
        super(server, oneSlot);
    }

    @Test
    public void fullLengthMismatchIsRejectedBeforePublishingHeaders() throws Throwable {
        for (String length : new String[] { "2", "4", "-1", "3, 4", "9223372036854775808" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "POST");
                ByteBuf content = ascii("abc");
                HttpObject message = full(content);
                ((HttpHeaders) message).addHeader("content-length", length);
                try {
                    reject(pipe, false, message);
                    assertTrue(content.isFree());
                    assertHealthyNextStream(pipe);
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void stagedLengthMismatchDoesNotPublishInvalidDataOrEndStream() throws Throwable {
        for (String body : new String[] { "ab", "abcd" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "POST");
                DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                headers.addHeader("content-length", "3");
                try {
                    free(sendAndOutBound(pipe, start(), headers));
                    ByteBuf content = ascii(body);
                    reject(pipe, true, new DefaultLastHttpContent(content).streamId(1));

                    assertTrue(content.isFree());
                    assertHealthyNextStream(pipe);
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void flowResumptionCountsEachContentObjectOnlyOnce() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "POST");
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            headers.addHeader("content-length", "3");
            ByteBuf body = ascii("abc");
            try {
                free(receiveAndOutBound(pipe, Http2Frame.settings(0, ByteBuffer.allocate(6).putShort((short) 4).putInt(1).array())));
                List<Http2Frame> first = sendAndOutBound(pipe, start(), headers, new DefaultHttpContent(body), new DefaultLastHttpContent(ByteBuf.EMPTY));
                try {
                    assertEquals(1, first.stream().filter(f -> {
                        return f.type() == Http2FrameType.DATA;
                    }).mapToInt(Http2Frame::payloadLength).sum());
                    assertFalse(body.isFree());
                } finally {
                    free(first);
                }
                pipe.channel().receiveData(Http2Frame.windowUpdate(1, ByteBuffer.allocate(4).putInt(2).array()));
                assertTrue(waitUntil(() -> pipe.channelOutbound().stream().anyMatch(item -> {
                    return item instanceof Http2Frame frame && frame.streamId() == 1 && Http2Flags.endStream(frame.flags());
                }), 1000));
                List<Http2Frame> rest = receiveAndOutBound(pipe);
                try {
                    assertEquals(2, rest.stream().filter(f -> {
                        return f.type() == Http2FrameType.DATA;
                    }).mapToInt(Http2Frame::payloadLength).sum());
                    assertTrue(Http2Flags.endStream(rest.get(rest.size() - 1).flags()));
                    assertTrue(body.isFree());
                    assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                } finally {
                    free(rest);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void incompleteBodyCannotBeTerminatedByTrailers() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, "POST");
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            headers.addHeader("content-length", "3");
            try {
                free(sendAndOutBound(pipe, start(), headers, new DefaultHttpContent(ascii("ab"))));
                reject(pipe, true, new DefaultTrailerHttpHeaders().streamId(1));
                assertHealthyNextStream(pipe);
            } finally {
                close(pipe);
            }
        });
    }
}
