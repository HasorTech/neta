/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.List;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}, fragmented={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2InboundConnectSemanticsTest extends Http2MessageSemanticsTestSupport {
    public Http2InboundConnectSemanticsTest(boolean server, boolean fragmented) {
        super(server, fragmented);
    }

    @Test
    public void classicConnectUsesAuthorityWithoutSchemeOrPath() throws Throwable {
        if (this.server) {
            acceptInitial(new String[] { ":method", "CONNECT", ":authority", "example.test:443" });
            rejectInitial(new String[] { ":method", "CONNECT", ":authority", "example.test:443", ":path", "/" });
            rejectInitial(new String[] { ":method", "CONNECT" });
        }
    }

    @Test
    public void connectedStreamRejectsTrailersAfterDecodingTheirDictionaryEntries() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false);
            HpackEncoder encoder = new HpackEncoder(4096);

            try {
                establishConnect(pipe, encoder, 200);
                List<Http2Frame> output = receiveAndOutBound(pipe, frames(encoder, 1, true, "x-after-error", "indexed-after-error"));
                try {
                    Http2Frame reset = findFrame(output, Http2FrameType.RST_STREAM);
                    assertNotNull(reset, "HEADERS must not be accepted on a connected stream");
                    assertEquals(1, reset.streamId());
                    assertEquals(Http2ErrorCode.PROTOCOL_ERROR, readHttp2UnsignedInt(reset.payload(), 0));
                    assertNull(findFrame(output, Http2FrameType.GOAWAY));
                } finally {
                    free(output);
                    free(drainQueue(pipe.channelInbound()));
                }
                assertHealthyNextStream(pipe, encoder, 3);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void connectSuccessUsesTunnelFramingInBothDirections() throws Throwable {
        for (int status : new int[] { 200, 204, 205 }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, false);
                try {
                    establishConnect(pipe, new HpackEncoder(4096), status);
                    byte[] bytes = new byte[] { 0, -1, 13, 10 };
                    List<HttpObject> received = receiveAndIntBound(pipe, Http2Frame.data(1, Http2Flags.END_STREAM, bytes));

                    try {
                        assertEquals(1, received.size());
                        assertFalse(received.get(0).isBad(), received.get(0).badReason());
                        assertInstanceOf(LastHttpContent.class, received.get(0));
                        assertArrayEquals(bytes, ((HttpContent) received.get(0)).content().asByteArray());
                    } finally {
                        free(received);
                    }

                    List<Http2Frame> sent = sendAndOutBound(pipe, new DefaultLastHttpContent(ascii("reply")).streamId(1));
                    try {
                        Http2Frame data = findFrame(sent, Http2FrameType.DATA);
                        assertNotNull(data, "tunnel remains writable after remote FIN");
                        assertTrue(Http2Flags.endStream(data.flags()));
                        assertEquals(5, data.payloadLength());
                        assertNull(findFrame(sent, Http2FrameType.RST_STREAM));
                    } finally {
                        free(sent);
                    }
                } finally {
                    close(pipe);
                }
            });
        }
    }

    private void establishConnect(VirtualPipe pipe, HpackEncoder encoder, int status) throws Throwable {
        if (this.server) {
            free(receiveAndIntBound(pipe, frames(encoder, 1, false, ":method", "CONNECT", ":authority", "example.test:443", "content-length", "0")));
            free(sendAndOutBound(pipe, new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.valueOf(status)).streamId(1)));
        } else {
            free(sendAndOutBound(pipe, new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.CONNECT, "example.test:443").streamId(1)));
            free(receiveAndIntBound(pipe, frames(encoder, 1, false, ":status", Integer.toString(status), "content-length", "0")));
        }
        assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
    }
}
