/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.List;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}, fragmented={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2InboundFieldRulesTest extends Http2MessageSemanticsTestSupport {
    public Http2InboundFieldRulesTest(boolean server, boolean fragmented) {
        super(server, fragmented);
    }

    @Test
    public void connectionFieldsAreStreamErrors() throws Throwable {
        for (String name : new String[] { "connection", "upgrade", "keep-alive", "proxy-connection", "transfer-encoding" }) {
            rejectInitial(append(initial(), name, "close"));
        }
    }

    @Test
    public void fieldNameSyntaxIsValidatedBeforePublication() throws Throwable {
        for (String name : new String[] { "X-test", "", " ", "x y", "x:y", "x\u0000", "x\u007f", "x\u0080" }) {
            rejectInitial(append(initial(), name, "value"));
        }
    }

    @Test
    public void fieldValuesRejectInjectionAndOuterWhitespace() throws Throwable {
        for (String value : new String[] { "a\r\nb", "a\u0000b", "a\nb", "a\u0001b", "a\u007fb", " value", "value ", "\tvalue", "value\t" }) {
            rejectInitial(append(initial(), "x-test", value));
        }
    }

    @Test
    public void malformedInitialFieldsOnlyProduceAnHttpErrorOnTheServer() throws Throwable {
        autoCloseNeta(neta -> {
            for (boolean peerEnded : new boolean[] { false, true }) {
                ProtoConfig config = new ProtoConfig();
                if (this.fragmented) {
                    config.setSndSlotSize(1);
                }
                VirtualPipe pipe = openVirtualPipe(neta, context -> context.addLast("http2", config, new Http2ObjectDuplex(this.server)), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                HpackEncoder peer = new HpackEncoder(4096);
                try {
                    free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[] { 0, 1, 0, 0, 0, 0 }), Http2Frame.settingsAck()));
                    if (!this.server) {
                        prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                    }
                    List<Http2Frame> outbound = receiveAndOutBound(pipe, frames(peer, 1, peerEnded, append(initial(), "X-test", "value")));
                    try {
                        Http2Frame reset = findFrame(outbound, Http2FrameType.RST_STREAM);
                        assertNotNull(reset, "malformed initial fields must fail the stream");
                        assertEquals(Http2ErrorCode.PROTOCOL_ERROR, readHttp2UnsignedInt(reset.payload(), reset.payloadOffset()));
                        Http2Frame rejection = findFrame(outbound, Http2FrameType.HEADERS);
                        if (this.server) {
                            assertNotNull(rejection, "send a 400 response before resetting the upload");
                            assertTrue(outbound.indexOf(rejection) < outbound.indexOf(reset));
                            assertEquals(1, rejection.streamId());
                            assertEquals(!peerEnded, Http2Flags.endStream(rejection.flags()));
                            assertEquals(0x20, rejection.payload()[rejection.payloadOffset()] & 0xff, "first outbound block applies the peer table reduction");
                            HttpHeaders fields = decodeHeaderBlock(rejection);
                            try {
                                assertEquals("400", fields.getString(":status"));
                            } finally {
                                fields.release();
                            }
                        } else {
                            assertNull(rejection, "clients do not accept malformed responses or answer them");
                        }
                        assertTrue(pipe.channelInbound().isEmpty(), "malformed fields reached the application");
                        assertNull(findFrame(outbound, Http2FrameType.GOAWAY));
                    } finally {
                        free(outbound);
                    }
                    assertHealthyNextStream(pipe, peer, 3);
                } finally {
                    close(pipe);
                }
            }
        });
    }

    @Test
    public void unknownDuplicateAndOutOfOrderPseudoFieldsAreRejected() throws Throwable {
        rejectInitial(append(initial(), ":unknown", "value"));
        String pseudo = this.server ? ":method" : ":status";
        String value = this.server ? "GET" : "200";
        rejectInitial(append(initial(), pseudo, value));
        rejectInitial(append(new String[] { "x-first", "value" }, initial()));
        rejectInitial(this.server ? new String[] { ":status", "200" } : requestFields());
    }

    @Test
    public void mandatoryPseudoFieldsAndValuesAreChecked() throws Throwable {
        if (this.server) {
            rejectInitial(new String[] { ":method", "GET", ":path", "/" });
            rejectInitial(new String[] { ":method", "GET", ":scheme", "http" });
            rejectInitial(new String[] { ":scheme", "http", ":path", "/" });
            rejectInitial(new String[] { ":method", "G ET", ":scheme", "http", ":path", "/" });
            rejectInitial(new String[] { ":method", "GET", ":scheme", "1http", ":path", "/" });
            rejectInitial(new String[] { ":method", "GET", ":scheme", "http", ":path", "" });
        } else {
            for (String value : new String[] { "", "20", "2000", "+200", "abc", "101" }) {
                rejectInitial(new String[] { ":status", value });
            }
            rejectInitial(new String[] { "x-test", "value" });
        }
    }

    @Test
    public void invalidLowStatusesAreFinalServerErrors() throws Throwable {
        if (this.server) {
            return;
        }

        autoCloseNeta(neta -> {
            for (String status : new String[] { "000", "099" }) {
                VirtualPipe pipe = open(neta);
                try {
                    HpackEncoder encoder = new HpackEncoder(4096);
                    List<HttpObject> initial = receiveAndIntBound(pipe, frames(encoder, 1, false, ":status", status, "content-length", "3"));
                    try {
                        assertEquals(2, initial.size());
                        HttpResponse response = assertInstanceOf(HttpResponse.class, initial.get(0));
                        assertEquals(500, response.status().code());
                        assertTrue(response.status().isServerError());
                    } finally {
                        free(initial);
                    }

                    List<HttpObject> content = receiveAndIntBound(pipe, Http2Frame.data(1, Http2Flags.END_STREAM, new byte[] { 'a', 'b', 'c' }));
                    try {
                        assertEquals(1, content.size());
                        LastHttpContent last = assertInstanceOf(LastHttpContent.class, content.get(0));
                        assertEquals("abc", utf8(last.content()));
                    } finally {
                        free(content);
                    }
                    assertHealthyNextStream(pipe, encoder, 3);
                } finally {
                    close(pipe);
                }
            }
        });
    }

    @Test
    public void teOnlyAllowsRequestTrailers() throws Throwable {
        rejectInitial(append(initial(), "te", "gzip"));
        rejectInitial(append(initial(), "te", "trailers, gzip"));
        if (!this.server) {
            rejectInitial(append(initial(), "te", "trailers"));
        } else {
            acceptInitial(append(initial(), "te", "Trailers"));
        }
    }

    @Test
    public void legalRepeatedRegularFieldsAndObsTextArePreserved() throws Throwable {
        acceptInitial(append(initial(), "x-test", "a\tb", "x-test", "\u00ff", "x-empty", ""));
    }

    @Test
    public void rejectedFieldBlockStillUpdatesCompressionDictionary() throws Throwable {
        // The valid field AFTER the invalid empty name is indexed by the next stream.
        rejectInitial(append(initial(), "", "invalid", "x-after-error", "indexed-after-error"));
    }

    @Test
    public void authorityControlsRoutingAndSplitCookiesAreJoined() throws Throwable {
        if (!this.server) {
            return;
        }
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            try {
                List<HttpObject> result = receiveAndIntBound(pipe, frames(new HpackEncoder(4096), 1, true, append(initial(), "host", "EXAMPLE.test:80", "cookie", "a=1", "cookie", "b=2")));
                try {
                    assertEquals(3, result.size());
                    HttpHeaders fields = (HttpHeaders) result.get(1);
                    assertEquals("example.test", fields.getString("host"));
                    assertEquals(List.of("a=1; b=2"), fields.getValues("cookie"));
                } finally {
                    free(result);
                }
            } finally {
                close(pipe);
            }
        });
    }
}
