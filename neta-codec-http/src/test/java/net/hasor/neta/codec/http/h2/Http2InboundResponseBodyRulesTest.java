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
public class Http2InboundResponseBodyRulesTest extends Http2MessageSemanticsTestSupport {
    public Http2InboundResponseBodyRulesTest(boolean server, boolean fragmented) {
        super(server, fragmented);
    }

    @Test
    public void informationalResponseDoesNotTerminateStreamOrConsumeFinalHeaders() throws Throwable {
        if (this.server) {
            return;
        }
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            pipe.channelEvents().clear();
            HpackEncoder encoder = new HpackEncoder(4096);
            try {
                for (String status : new String[] { "103", "100" }) {
                    List<HttpObject> information = receiveAndIntBound(pipe, frames(encoder, 1, false, ":status", status));
                    try {
                        assertEquals(1, information.size());
                        assertInstanceOf(FullHttpResponse.class, information.get(0));
                        assertEquals(Integer.parseInt(status), ((HttpResponse) information.get(0)).status().code());
                        assertNull(findEvent(pipe.channelEvents(), Http2StreamCloseEvent.class));
                    } finally {
                        free(information);
                    }
                }
                List<HttpObject> response = receiveAndIntBound(pipe, frames(encoder, 1, true, ":status", "200", "content-length", "0"));
                try {
                    assertEquals(3, response.size());
                    assertEquals(200, ((HttpResponse) response.get(0)).status().code());
                    assertNotNull(findEvent(pipe.channelEvents(), Http2StreamCloseEvent.class));
                } finally {
                    free(response);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void informationalResponseCannotEndStream() throws Throwable {
        if (!this.server) {
            rejectInitial(new String[] { ":status", "103" });
        }
    }

    @Test
    public void bodylessResponseLengthIsMetadataButDataIsRejected() throws Throwable {
        if (this.server) {
            return;
        }
        for (String status : new String[] { "204", "304" }) {
            acceptInitial(new String[] { ":status", status, "content-length", "123" });
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                try {
                    free(receiveAndIntBound(pipe, frames(new HpackEncoder(4096), 1, false, ":status", status, "content-length", "123")));
                    free(receiveAndOutBound(pipe, Http2Frame.data(1, Http2Flags.END_STREAM, new byte[] { 'x' })));
                    assertResetEvent(pipe, 1);
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void resetContentRejectsAnExplicitNonzeroLengthBeforePublication() throws Throwable {
        if (!this.server) {
            rejectInitial(false, ":status", "205", "content-length", "1", "x-after-error", "indexed-after-error");
        }
    }

    @Test
    public void resetContentRejectsDataWithoutALengthAndKeepsTheConnection() throws Throwable {
        if (this.server) {
            return;
        }
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            HpackEncoder encoder = new HpackEncoder(4096);
            try {
                free(receiveAndIntBound(pipe, frames(encoder, 1, false, ":status", "205", "x-after-error", "indexed-after-error")));
                List<Http2Frame> output = receiveAndOutBound(pipe, Http2Frame.data(1, Http2Flags.END_STREAM, new byte[] { 'x' }));
                try {
                    assertResetEvent(pipe, 1);
                    assertNull(findFrame(output, Http2FrameType.GOAWAY));
                } finally {
                    free(output);
                }

                List<HttpObject> input = drainQueue(pipe.channelInbound());
                try {
                    assertTrue(input.stream().noneMatch(item -> item instanceof LastHttpContent && !item.isBad()));
                } finally {
                    free(input);
                }
                assertHealthyNextStream(pipe, encoder, 3);
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void resetContentAcceptsEmptyHeadersAndEmptyDataTermination() throws Throwable {
        if (this.server) {
            return;
        }
        for (String[] fields : List.of(new String[] { ":status", "205" }, new String[] { ":status", "205", "content-length", "0" })) {
            acceptInitial(fields);
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                try {
                    free(receiveAndIntBound(pipe, frames(new HpackEncoder(4096), 1, false, fields)));
                    List<HttpObject> input = receiveAndIntBound(pipe, Http2Frame.data(1, Http2Flags.END_STREAM, new byte[0]));
                    try {
                        assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                        assertEquals(1, input.size());
                        LastHttpContent content = assertInstanceOf(LastHttpContent.class, input.get(0));
                        assertFalse(content.isBad());
                        assertEquals(0, content.content().readableBytes());
                    } finally {
                        free(input);
                    }
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void noContentResponseTrailersAreRejected() throws Throwable {
        rejectResponseTrailers(204);
    }

    @Test
    public void notModifiedResponseTrailersAreRejected() throws Throwable {
        rejectResponseTrailers(304);
    }

    private void rejectResponseTrailers(int status) throws Throwable {
        if (this.server) {
            return;
        }
        for (HttpMethod method : new HttpMethod[] { HttpMethod.GET, HttpMethod.HEAD }) {
            for (boolean empty : new boolean[] { false, true }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta, false);
                    HpackEncoder encoder = new HpackEncoder(4096);

                    try {
                        prepareHttp2ResponseDecoder(pipe, 1, method, "/");
                        free(receiveAndIntBound(pipe, frames(encoder, 1, false, ":status", Integer.toString(status))));
                        Object[] trailing = frames(encoder, 1, true, empty ? new String[0] : new String[] { "x-after-error", "indexed-after-error" });
                        pipe.channel().receiveData(trailing);
                        // A concurrent virtual transport writer can deliver the reset after receiveData returns.
                        assertTrue(waitUntil(() -> pipe.channelOutbound().stream().anyMatch(item -> item instanceof Http2Frame frame && frame.type() == Http2FrameType.RST_STREAM), 2000), "trailers must trigger a stream reset for status " + status);
                        List<Http2Frame> output = drainQueue(pipe.channelOutbound());

                        try {
                            Http2Frame reset = findFrame(output, Http2FrameType.RST_STREAM);
                            assertNotNull(reset, "trailers must be rejected for status " + status);
                            assertEquals(1, reset.streamId());
                            assertEquals(Http2ErrorCode.PROTOCOL_ERROR, readHttp2UnsignedInt(reset.payload(), 0));
                            assertNull(findFrame(output, Http2FrameType.GOAWAY));
                        } finally {
                            free(output);
                        }
                        List<HttpObject> result = drainQueue(pipe.channelInbound());
                        try {
                            assertEquals(1, result.size());
                            assertInstanceOf(LastHttpContent.class, result.get(0));
                            assertTrue(result.get(0).isBad());
                        } finally {
                            free(result);
                        }

                        assertResetEvent(pipe, 1);
                        assertHealthyNextStream(pipe, encoder, 3);
                    } finally {
                        close(pipe);
                    }
                });
            }
        }
    }

    @Test
    public void emptyResponseTrailersRemainValidForHeadAndResetContent() throws Throwable {
        if (this.server) {
            return;
        }
        for (HttpMethod method : new HttpMethod[] { HttpMethod.GET, HttpMethod.HEAD }) {
            for (int status : new int[] { 200, 205 }) {
                for (boolean empty : new boolean[] { false, true }) {
                    autoCloseNeta(neta -> {
                        VirtualPipe pipe = open(neta, false);
                        HpackEncoder encoder = new HpackEncoder(4096);

                        try {
                            prepareHttp2ResponseDecoder(pipe, 1, method, "/");
                            free(receiveAndIntBound(pipe, frames(encoder, 1, false, ":status", Integer.toString(status), "content-length", method == HttpMethod.HEAD ? "123" : "0")));
                            List<HttpObject> result = receiveAndIntBound(pipe, frames(encoder, 1, true, empty ? new String[0] : new String[] { "x-after-error", "indexed-after-error" }));
                            try {
                                assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                                assertEquals(2, result.size());
                                assertInstanceOf(TrailerHttpHeaders.class, result.get(0));
                                assertEquals(empty ? null : "indexed-after-error", ((HttpHeaders) result.get(0)).getString("x-after-error"));
                                assertInstanceOf(LastHttpContent.class, result.get(1));
                                assertFalse(result.get(1).isBad());
                            } finally {
                                free(result);
                            }
                            assertHealthyNextStream(pipe, encoder, 3);
                        } finally {
                            close(pipe);
                        }
                    });
                }
            }
        }
    }

    @Test
    public void headResponseLengthDoesNotRequireContent() throws Throwable {
        if (this.server) {
            return;
        }
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, false);
            try {
                DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.HEAD, "/");
                request.scheme("https");
                request.addHeader("host", "example.test");
                free(sendAndOutBound(pipe, request));
                List<HttpObject> result = receiveAndIntBound(pipe, frames(new HpackEncoder(4096), 1, true, ":status", "200", "content-length", "123"));
                try {
                    assertEquals(3, result.size());
                    assertEquals("123", ((HttpHeaders) result.get(1)).getString("content-length"));
                    assertFalse(result.get(2).isBad());
                } finally {
                    free(result);
                }
            } finally {
                close(pipe);
            }
        });
    }
}
