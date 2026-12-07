/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpExpectationAggregationTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { false }, { true } });
    }

    private final boolean oneSlot;

    public HttpExpectationAggregationTest(boolean oneSlot) {
        this.oneSlot = oneSlot;
    }

    @Test
    public void combinedContinueListProducesExactlyOneInterimResponse() throws Throwable {
        verify(HttpVersion.HTTP_1_1, "Expect: ,100-Continue, ,100-continue,\r\n", 100);
    }

    @Test
    public void repeatedContinueFieldsProduceExactlyOneInterimResponse() throws Throwable {
        verify(HttpVersion.HTTP_1_1, "Expect: 100-continue\r\nExpect: 100-CONTINUE\r\n", 100);
    }

    @Test
    public void blankFirstFieldCannotHideALaterContinue() throws Throwable {
        verify(HttpVersion.HTTP_1_1, "Expect: \t\r\nExpect: 100-continue\r\n", 100);
    }

    @Test
    public void emptyMembersDoNotInventAnExpectation() throws Throwable {
        verify(HttpVersion.HTTP_1_1, "Expect: , ,\t,\r\n", 0);
    }

    @Test
    public void allMembersAreCheckedBeforeAcceptingTheBody() throws Throwable {
        for (String fields : new String[] { "Expect: 100-continue\r\nExpect: unsupported\r\n", "Expect: \t\r\nExpect: unsupported\r\n", "Expect: 100-continue, extension=\"one,100-continue,two\"\r\n", "Expect: extension=\"one,100-continue,two\", 100-continue\r\n", "Expect: 100-continue=yes\r\n", "Expect: 100-continue; mode=fast\r\n" }) {
            verify(HttpVersion.HTTP_1_1, fields, 417);
        }
    }

    @Test
    public void http10IgnoresKnownExpectationLists() throws Throwable {
        verify(HttpVersion.HTTP_1_0, "Expect: ,100-Continue, ,100-continue,\r\n", 0);
    }

    @Test
    public void outboundAggregationDoesNotAnswerItsOwnExpectations() throws Throwable {
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            for (boolean duplex : new boolean[] { false, true }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = openOutbound(neta, duplex);
                    for (String expectation : new String[] { "100-continue", "extension=\"one,two\"" }) {
                        List<HttpObject> output = sendAndOutBound(pipe, new DefaultHttpRequest(version, HttpMethod.POST, "/upload"), new DefaultLastHttpHeaders().addHeader(HttpHeaderNames.EXPECT, expectation).addHeader(HttpHeaderNames.CONTENT_LENGTH, "3"));
                        try {
                            assertTrue(output.isEmpty(), "outbound request aggregation generated a response");
                        } finally {
                            free(output);
                        }

                        ByteBuf content = ascii("abc");
                        output = sendAndOutBound(pipe, new DefaultLastHttpContent(content));
                        try {
                            assertEquals(1, output.size());
                            assertInstanceOf(FullHttpRequest.class, output.get(0));
                            FullHttpRequest full = (FullHttpRequest) output.get(0);
                            assertEquals(expectation, full.getString(HttpHeaderNames.EXPECT));
                            assertEquals("abc", utf8(full.content()));
                        } finally {
                            free(output);
                        }

                        assertEquals(0, content.refCnt());
                    }

                    assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                });
            }
        }
    }

    @Test
    public void outboundSizeLimitsCannotManufactureAResponse() throws Throwable {
        for (boolean duplex : new boolean[] { false, true }) {
            for (boolean declared : new boolean[] { false, true }) {
                autoCloseNeta(neta -> {
                    VirtualPipe pipe = openOutbound(neta, duplex);
                    DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                    headers.setHeader(declared ? HttpHeaderNames.CONTENT_LENGTH : HttpHeaderNames.TRANSFER_ENCODING, declared ? "17" : "chunked");
                    List<HttpObject> output = sendAndOutBound(pipe, new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/oversize"));
                    try {
                        if (!declared) {
                            output.addAll(sendAndOutBound(pipe, headers));
                        }
                        HttpObject rejected = declared ? headers : new DefaultLastHttpContent(ascii("0123456789abcdefg"));
                        ExecutionException failure = assertThrows(ExecutionException.class, () -> pipe.channel().sendData(rejected).get());
                        assertInstanceOf(HttpContentTooLargeException.class, failure.getCause());

                        output.addAll(drainQueue(pipe.channelOutbound()));

                        assertTrue(output.isEmpty(), "local aggregation failure generated a remote response");
                        assertFalse(pipe.channelOutboundErrors().isEmpty());
                        for (Throwable error : pipe.channelOutboundErrors()) {
                            assertInstanceOf(HttpContentTooLargeException.class, error, error.toString());
                        }
                    } finally {
                        free(output);
                    }
                });
            }
        }
    }

    private VirtualPipe openOutbound(NetManager neta, boolean duplex) throws Throwable {
        return openVirtualPipe(neta, ctx -> {
            ProtoConfig limits = new ProtoConfig();
            if (this.oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            if (duplex) {
                ctx.addLast("aggregate", limits, new HttpClientDuplexAggregator(16));
            } else {
                ctx.addLastEncoder("aggregate", limits, new HttpRequestAggregator(16, false));
            }
        }, VrtSoConfig.asClient());
    }

    private void verify(HttpVersion version, String fields, int status) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (this.oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                ctx.addLast("http", limits, new HttpServerDuplex());
                ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
            }, VrtSoConfig.asServer());
            try {
                free(receiveAndIntBound(pipe, ascii("POST / " + version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n" + fields + "Content-Length: 3\r\n\r\n")));
                String wire = text(drainQueue(pipe.channelOutbound()));
                if (status == 100) {
                    assertEquals("HTTP/1.1 100 Continue\r\n\r\n", wire);
                } else if (status == 417) {
                    assertTrue(wire.startsWith("HTTP/1.1 417 "), wire);
                    assertFalse(wire.contains("100 Continue"), wire);
                } else {
                    assertEquals("", wire);
                }
                List<HttpObject> body = receiveAndIntBound(pipe, ascii("abc"));
                try {
                    assertEquals(status == 417 ? 0 : 1, body.size());
                    if (status != 417) {
                        assertEquals("abc", utf8(((FullHttpRequest) body.get(0)).content()));

                        FullHttpResponse response = new DefaultFullHttpResponse(version, HttpStatus.OK);
                        response.setHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
                        response.setHeader(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
                        free(sendAndOutBound(pipe, response));
                    }
                } finally {
                    free(body);
                }

                List<HttpObject> next = receiveAndIntBound(pipe, ascii("POST /next " + version + "\r\nHost: localhost\r\nConnection: keep-alive\r\nContent-Length: 3\r\n\r\ndef"));
                try {
                    assertEquals(1, next.size());
                    assertEquals("def", utf8(((FullHttpRequest) next.get(0)).content()));
                    assertEquals("", text(drainQueue(pipe.channelOutbound())));
                    assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                    assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                } finally {
                    free(next);
                }
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }
}
