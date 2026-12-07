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
public class Http2EncoderFieldRulesTest extends Http2EncoderSemanticsTestSupport {
    public Http2EncoderFieldRulesTest(boolean server, boolean oneSlot) {
        super(server, oneSlot);
    }

    @Test
    public void fieldSyntaxAndUnexpectedPseudoHeadersAreNotSilentlyForwarded() throws Throwable {
        for (String[] field : new String[][] { { "bad name", "x" }, { "x-value", "a\rb" }, { "x-value", " leading" }, { ":unknown", "x" }, { ":status", "200" }, { "te", "gzip" }, { "upgrade", "websocket" } }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "POST");
                HttpObject message = full(ByteBuf.EMPTY);
                ((HttpHeaders) message).addHeader(field[0], field[1]);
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
    public void invalidMaxForwardsNeverReachesTheWire() throws Throwable {
        if (this.server) {
            return;
        }
        for (String value : List.of("", "+1", "-1", "1,2", "1 2", "9a")) {
            for (boolean staged : new boolean[] { false, true }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta, "GET");
                    try {
                        if (staged) {
                            DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                            fields.addHeader("mAx-FoRwArDs", value);
                            reject(pipe, false, start(), fields);
                        } else {
                            HttpObject request = full(ByteBuf.EMPTY);
                            ((HttpHeaders) request).addHeader("mAx-FoRwArDs", value);
                            reject(pipe, false, request);
                        }
                        HttpObject next = full(ByteBuf.EMPTY).streamId(3);
                        ((HttpHeaders) next).addHeader("max-forwards", "00018446744073709551616");
                        List<Http2Frame> output = sendAndOutBound(pipe, next);
                        try {
                            HttpHeaders decoded = decodeHeaderBlock(findFrame(streamFrames(output, 3), Http2FrameType.HEADERS));
                            try {
                                assertEquals("00018446744073709551616", decoded.getString("max-forwards"));
                            } finally {
                                decoded.release();
                            }
                        } finally {
                            free(output);
                        }
                    } finally {
                        close(pipe);
                    }
                });
            }
        }
    }

    @Test
    public void invalidNegotiationWeightsNeverReachTheWire() throws Throwable {
        for (String[] field : new String[][] { { "accept", "text/plain;note=\"a,b;q=0.1234\"" }, { "accept-encoding", "gzip" } }) {
            for (boolean staged : new boolean[] { false, true }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta, "GET");
                    try {
                        if (staged) {
                            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                            headers.addHeader(field[0], field[1] + ";q=0.1234");
                            reject(pipe, false, start(), headers);
                        } else {
                            HttpObject message = full(ByteBuf.EMPTY);
                            ((HttpHeaders) message).addHeader(field[0], field[1] + ";q=0.1234");
                            reject(pipe, false, message);
                        }
                        HttpObject healthy = full(ByteBuf.EMPTY).streamId(3);
                        ((HttpHeaders) healthy).addHeader(field[0], field[1] + ";q=0.125");
                        List<Http2Frame> output = sendAndOutBound(pipe, healthy);
                        try {
                            Http2Frame block = findFrame(streamFrames(output, 3), Http2FrameType.HEADERS);
                            assertNotNull(block);
                            HttpHeaders decoded = decodeHeaderBlock(block);
                            try {
                                assertEquals(field[1] + ";q=0.125", decoded.getString(field[0]));
                            } finally {
                                decoded.release();
                            }
                        } finally {
                            free(output);
                        }
                    } finally {
                        close(pipe);
                    }
                });
            }
        }
    }

    @Test
    public void http1TranslationRemovesUpgradeAndConnectionOptions() throws Throwable {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            for (boolean staged : new boolean[] { false, true }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta, "GET");
                    try {
                        List<Http2Frame> output;
                        if (staged) {
                            HttpObject start = this.server ? new DefaultHttpResponse(version, HttpStatus.OK) : new DefaultHttpRequest(version, HttpMethod.GET, "/").scheme("https");
                            DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                            addHttp1ConnectionFields(fields);
                            output = sendAndOutBound(pipe, start.streamId(1), fields.streamId(1), new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1));
                        } else {
                            HttpObject full = this.server ? new DefaultFullHttpResponse(version, HttpStatus.OK) : new DefaultFullHttpRequest(version, HttpMethod.GET, "/").scheme("https");
                            addHttp1ConnectionFields((HttpHeaders) full);
                            output = sendAndOutBound(pipe, full.streamId(1));
                        }

                        try {
                            assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                            List<Http2Frame> frames = streamFrames(output, 1);
                            assertFalse(frames.isEmpty());
                            assertEquals(Http2FrameType.HEADERS, frames.get(0).type());
                            assertTrue(Http2Flags.endStream(frames.get(frames.size() - 1).flags()));
                            HttpHeaders translated = decodeHeaderBlock(frames.get(0));
                            try {
                                assertEquals(this.server ? "200" : "GET", translated.getString(this.server ? ":status" : ":method"));
                                assertEquals("retained", translated.getString("x-end-to-end"));
                                assertNull(translated.getString("upgrade"));
                                assertNull(translated.getString("connection"));
                                assertNull(translated.getString("x-hop"));
                            } finally {
                                translated.release();
                            }
                        } finally {
                            free(output);
                        }
                    } finally {
                        close(pipe);
                    }
                });
            }
        }
    }

    private static void addHttp1ConnectionFields(HttpHeaders fields) {
        fields.addHeader("connection", "Upgrade, X-Hop");
        fields.addHeader("upgrade", "otherprotocol/1");
        fields.addHeader("x-hop", "remove");
        fields.addHeader("x-end-to-end", "retained");
        fields.addHeader("host", "example.test");
    }

    @Test
    public void methodNotAllowedRequiresAllowInFullAndStagedResponses() throws Throwable {
        if (!this.server) {
            return;
        }

        for (boolean staged : new boolean[] { false, true }) {
            for (String allow : new String[] { null, "", "GET, HEAD" }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = open(neta, "GET");
                    try {
                        HttpHeaders headers = staged ? new DefaultLastHttpHeaders() : new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.METHOD_NOT_ALLOWED);
                        if (allow != null) {
                            headers.addHeader(HttpHeaderNames.ALLOW, allow);
                        }
                        headers.streamId(1);
                        HttpObject[] metadata = staged ? new HttpObject[] { new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.METHOD_NOT_ALLOWED).streamId(1), headers } : new HttpObject[] { headers };
                        if (allow == null) {
                            reject(pipe, false, metadata);
                            assertHealthyNextStream(pipe);
                            return;
                        }

                        List<Http2Frame> frames = sendAndOutBound(pipe, (Object[]) metadata);
                        try {
                            Http2Frame frame = streamFrames(frames, 1).get(0);
                            assertEquals(Http2FrameType.HEADERS, frame.type());
                            HttpHeaders received = new HpackDecoder(4096, 65536).decode(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                            try {
                                assertEquals("405", received.getString(HttpHeaderNames.PSEUDO_STATUS));
                                assertEquals(allow, received.getString(HttpHeaderNames.ALLOW));
                            } finally {
                                received.release();
                            }
                        } finally {
                            free(frames);
                        }
                        if (staged) {
                            free(sendAndOutBound(pipe, new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1)));
                        }
                    } finally {
                        close(pipe);
                    }
                });
            }
        }
    }

    @Test
    public void nativeHttp2CannotOriginateAnUpgradeRequiredResponse() throws Throwable {
        if (!this.server) {
            return;
        }

        for (boolean staged : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "GET");
                try {
                    if (staged) {
                        reject(pipe, false, new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.UPGRADE_REQUIRED).streamId(1), new DefaultLastHttpHeaders().streamId(1));
                    } else {
                        reject(pipe, false, new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.UPGRADE_REQUIRED).streamId(1));
                    }
                    assertHealthyNextStream(pipe);
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void translatedUpgradeRequiredResponseRetainsItsStatusWithoutUpgradeFields() throws Throwable {
        if (!this.server) {
            return;
        }

        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1)) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "GET");
                try {
                    FullHttpResponse response = new DefaultFullHttpResponse(version, HttpStatus.UPGRADE_REQUIRED);
                    addHttp1ConnectionFields(response);
                    List<Http2Frame> output = sendAndOutBound(pipe, response.streamId(1));
                    try {
                        List<Http2Frame> frames = streamFrames(output, 1);
                        assertEquals(1, frames.size());
                        assertEquals(Http2FrameType.HEADERS, frames.get(0).type());
                        assertTrue(Http2Flags.endStream(frames.get(0).flags()));
                        HttpHeaders fields = decodeHeaderBlock(frames.get(0));
                        try {
                            assertEquals("426", fields.getString(":status"));
                            assertEquals("retained", fields.getString("x-end-to-end"));
                            assertNull(fields.getString("upgrade"));
                            assertNull(fields.getString("connection"));
                            assertNull(fields.getString("x-hop"));
                        } finally {
                            fields.release();
                        }
                    } finally {
                        free(output);
                    }
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void authenticationStatusRequiresMatchingChallengeInInitialFields() throws Throwable {
        if (!this.server) {
            return;
        }
        for (HttpStatus status : List.of(HttpStatus.UNAUTHORIZED, HttpStatus.PROXY_AUTHENTICATION_REQUIRED)) {
            String field = status == HttpStatus.UNAUTHORIZED ? "www-authenticate" : "proxy-authenticate";
            for (boolean staged : new boolean[] { false, true }) {
                for (String invalid : new String[] { null, ",", "Basic realm=\"open", "Digest realm=\"a\", REALM=\"b\"" }) {
                    autoCloseNeta(neta -> {
                        VirtualPipe pipe = open(neta, "GET");
                        try {
                            if (staged) {
                                DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                                if (invalid != null) {
                                    fields.addHeader(field, invalid);
                                }
                                reject(pipe, false, new DefaultHttpResponse(HttpVersion.HTTP_2_0, status).streamId(1), fields.streamId(1));
                            } else {
                                FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, status);
                                if (invalid != null) {
                                    response.addHeader(field, invalid);
                                }
                                reject(pipe, false, response.streamId(1));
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
    public void unicodeFieldNamesCannotBecomeAsciiInitialFields() throws Throwable {
        rejectUnicodeField(false, false);
    }

    @Test
    public void unicodeFieldNamesCannotBecomeAsciiFullTrailers() throws Throwable {
        rejectUnicodeField(true, false);
    }

    @Test
    public void unicodeFieldNamesCannotBecomeAsciiStagedFields() throws Throwable {
        rejectUnicodeField(false, true);
    }

    @Test
    public void unicodeFieldNamesCannotBecomeAsciiStagedTrailers() throws Throwable {
        rejectUnicodeField(true, true);
    }

    private void rejectUnicodeField(boolean trailers, boolean staged) throws Throwable {
        for (String name : new String[] { "X-\u212Aey", "X-\u0130d", "X-\u017Fuffix" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "POST");
                try {
                    if (staged) {
                        if (trailers) {
                            free(sendAndOutBound(pipe, start(), new DefaultLastHttpHeaders()));
                            DefaultTrailerHttpHeaders fields = new DefaultTrailerHttpHeaders();
                            fields.streamId(1);
                            fields.addHeader(name, "value");
                            reject(pipe, true, fields);
                        } else {
                            DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                            fields.addHeader(name, "value");
                            reject(pipe, false, start(), fields);
                        }
                    } else {
                        ByteBuf content = ascii("body");
                        HttpObject message = full(content);
                        HttpHeaders fields = trailers ? (this.server ? ((FullHttpResponse) message).trailingHeaders() : ((FullHttpRequest) message).trailingHeaders()) : (HttpHeaders) message;
                        fields.addHeader(name, "value");
                        reject(pipe, false, message);
                        assertTrue(content.isFree());
                    }
                    assertHealthyNextStream(pipe);
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void reasonMutationRemainsLocalMetadataAndCannotCreateHttp2Fields() throws Throwable {
        if (!this.server) {
            return;
        }
        for (String reason : new String[] { null, "custom", "bad\r\nX-Injected: yes", "\u010a" }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta, "GET");
                DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
                response.streamId(1);
                response.reasonText(reason);
                try {
                    List<Http2Frame> frames = sendAndOutBound(pipe, response);
                    try {
                        List<Http2Frame> messages = streamFrames(frames, 1);
                        assertEquals(1, messages.size());
                        assertEquals(Http2FrameType.HEADERS, messages.get(0).type());
                        assertTrue(Http2Flags.endStream(messages.get(0).flags()));
                        HttpHeaders fields = decodeHeaderBlock(messages.get(0));
                        try {
                            assertEquals(1, fields.headerSize());
                            assertEquals("200", fields.getString(":status"));
                        } finally {
                            fields.release();
                        }

                        assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                        assertHealthyNextStream(pipe);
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
