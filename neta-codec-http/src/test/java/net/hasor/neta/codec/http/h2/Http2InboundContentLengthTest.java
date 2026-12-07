/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.List;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}, fragmented={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2InboundContentLengthTest extends Http2MessageSemanticsTestSupport {
    public Http2InboundContentLengthTest(boolean server, boolean fragmented) {
        super(server, fragmented);
    }

    @Test
    public void invalidContentLengthsAreRejected() throws Throwable {
        for (String value : new String[] { "", "-1", "+1", "1x", "1,2", "9223372036854775808" }) {
            rejectInitial(append(initial(), "content-length", value));
        }
        rejectInitial(append(initial(), "content-length", "0", "content-length", "1"));
    }

    @Test
    public void endStreamOnInitialHeadersChecksContentLength() throws Throwable {
        rejectInitial(append(initial(), "content-length", "1"));
        acceptInitial(append(initial(), "content-length", "0", "content-length", "00"));
    }

    @Test
    public void dataOverrunAndUnderrunResetOnlyTheirStream() throws Throwable {
        for (int count : new int[] { 2, 4 }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                HpackEncoder encoder = new HpackEncoder(4096);

                try {
                    free(receiveAndIntBound(pipe, frames(encoder, 1, false, append(initial(), "content-length", "3"))));
                    free(receiveAndOutBound(pipe, Http2Frame.data(1, Http2Flags.END_STREAM, new byte[count])));
                    assertResetEvent(pipe, 1);
                    List<HttpObject> failed = drainQueue(pipe.channelInbound());
                    try {
                        assertEquals(1, failed.size());
                        assertInstanceOf(LastHttpContent.class, failed.get(0));
                        assertTrue(failed.get(0).isBad());
                    } finally {
                        free(failed);
                    }
                    assertHealthyNextStream(pipe, encoder, 3);
                } finally {
                    close(pipe);
                }
            });
        }
    }

    @Test
    public void paddingIsNotMessageContent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            try {
                free(receiveAndIntBound(pipe, frames(new HpackEncoder(4096), 1, false, append(initial(), "content-length", "3"))));
                List<HttpObject> result = receiveAndIntBound(pipe, Http2Frame.data(1, Http2Flags.PADDED | Http2Flags.END_STREAM, new byte[] { 2, 'a', 'b', 'c', 0, 0 }));
                try {
                    assertEquals(1, result.size());
                    assertFalse(result.get(0).isBad());
                    assertEquals("abc", utf8(((HttpContent) result.get(0)).content()));
                } finally {
                    free(result);
                }
                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void aggregateKeepsBadTerminalStateInsteadOfPublishingSuccess() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, context -> {
                context.addLast("http2", new Http2ObjectDuplex(this.server));
                context.addLastDecoder("aggregate", this.server ? new HttpRequestAggregator() : new HttpResponseAggregator());
            }, this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            try {
                free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
                if (!this.server) {
                    prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                }
                free(receiveAndIntBound(pipe, frames(new HpackEncoder(4096), 1, false, append(initial(), "content-length", "3"))));
                List<HttpObject> result = receiveAndIntBound(pipe, Http2Frame.data(1, Http2Flags.END_STREAM, new byte[2]));
                try {
                    assertEquals(1, result.size());
                    assertTrue(result.get(0).isBad());
                    assertTrue(result.get(0).badReason().contains("PROTOCOL_ERROR"));
                } finally {
                    free(result);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void equalCombinedLengthsAreNormalizedBeforePublication() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            try {
                List<HttpObject> result = receiveAndIntBound(pipe, frames(new HpackEncoder(4096), 1, true, append(initial(), "content-length", "0, 00", "content-length", "000")));
                try {
                    assertEquals(3, result.size());
                    assertEquals(List.of("0"), ((HttpHeaders) result.get(1)).getValues("content-length"));
                } finally {
                    free(result);
                }
            } finally {
                close(pipe);
            }
        });
    }

    @Test
    public void contentLengthAccumulatesThroughDataAndFinalTrailers() throws Throwable {
        for (boolean truncated : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = open(neta);
                HpackEncoder encoder = new HpackEncoder(4096);

                try {
                    free(receiveAndIntBound(pipe, frames(encoder, 1, false, append(initial(), "content-length", "3"))));
                    free(receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[] { 'a' })));
                    if (!truncated) {
                        free(receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[] { 'b', 'c' })));
                    }
                    List<HttpObject> result = receiveAndIntBound(pipe, frames(encoder, 1, true, "x-end", "yes"));
                    try {
                        if (truncated) {
                            assertResetEvent(pipe, 1);
                            assertEquals(1, result.size());
                            assertTrue(result.get(0).isBad());
                        } else {
                            assertEquals(2, result.size());
                            assertInstanceOf(TrailerHttpHeaders.class, result.get(0));
                            assertInstanceOf(LastHttpContent.class, result.get(1));
                            assertFalse(result.get(1).isBad());
                        }
                    } finally {
                        free(result);
                    }
                } finally {
                    close(pipe);
                }
            });
        }
    }
}
