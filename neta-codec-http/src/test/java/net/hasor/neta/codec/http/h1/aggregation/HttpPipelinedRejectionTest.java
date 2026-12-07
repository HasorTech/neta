/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.aggregation;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "first={0}, oneSlot={1}, coalesced={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HttpPipelinedRejectionTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (boolean coalesced : new boolean[] { false, true }) {
                    result.add(new Object[] { version, oneSlot, coalesced });
                }
            }
        }

        return result;
    }

    private final HttpVersion firstVersion;
    private final boolean     oneSlot;
    private final boolean     coalesced;

    public HttpPipelinedRejectionTest(HttpVersion firstVersion, boolean oneSlot, boolean coalesced) {
        this.firstVersion = firstVersion;
        this.oneSlot = oneSlot;
        this.coalesced = coalesced;
    }

    @Test
    public void invalidStartLineFollowsTheEarlierFinal() throws Throwable {
        verify("GET /second HTTP/1.x\r\nHost: localhost\r\n\r\n", 400, true);
    }

    @Test
    public void overlongStartLineFollowsTheEarlierFinal() throws Throwable {
        verify("GET /" + "x".repeat(9000) + " HTTP/1.1\r\nHost: localhost\r\n\r\n", 414, true);
    }

    @Test
    public void oversizedHeaderFollowsTheEarlierFinal() throws Throwable {
        verify("GET /second HTTP/1.1\r\nHost: localhost\r\nX-Large: " + "x".repeat(9000) + "\r\n\r\n", 431, true);
    }

    @Test
    public void incompleteBodyAtEofFollowsTheEarlierFinal() throws Throwable {
        verify("POST /second HTTP/1.1\r\nHost: localhost\r\nContent-Length: 8\r\n\r\nabc", 400, true, 1, false, true);
    }

    @Test
    public void incompleteHeaderAtEofFollowsTheEarlierFinal() throws Throwable {
        verify("POST /second HTTP/1.1\r\nHost: localhost\r\nX-Unfinished: value", 400, true, 1, false, true);
    }

    @Test
    public void invalidHeaderFollowsTheEarlierFinal() throws Throwable {
        verify("POST /second HTTP/1.1\r\nHost: localhost\r\nContent-Length: invalid\r\n\r\n", 400, true);
    }

    @Test
    public void invalidChunkDelimiterFollowsTheEarlierFinal() throws Throwable {
        verify("POST /second HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n1\r\naX\r\n", 400, true);
    }

    @Test
    public void overgrownChunkedContentFollowsTheEarlierFinal() throws Throwable {
        verify("POST /second HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n11\r\n0123456789abcdefg\r\n0\r\n\r\n", 413, false);
    }

    @Test
    public void malformedExpectedContentStillFollowsTheEarlierFinal() throws Throwable {
        verify("POST /second HTTP/1.1\r\nHost: localhost\r\nExpect: 100-continue\r\nTransfer-Encoding: chunked\r\n\r\n1\r\naX\r\n", 400, true);
    }

    @Test
    public void malformedRequestWaitsForEveryEarlierResponse() throws Throwable {
        verify("GET /second HTTP/1.x\r\nHost: localhost\r\n\r\n", 400, true, 2, false);
    }

    @Test
    public void malformedRequestWaitsForTheEarlierResponseBody() throws Throwable {
        verify("GET /second HTTP/1.x\r\nHost: localhost\r\n\r\n", 400, true, 1, true);
    }

    @Test
    public void malformedDiscardedContentDoesNotGenerateAnotherFinal() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = this.openPipe(neta);
            try {
                String first = "GET /first " + this.firstVersion + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n";
                String second = "POST /second HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n11\r\n0123456789abcdefg\r\n";
                if (this.coalesced) {
                    free(receiveAndIntBound(pipe, ascii(first + second)));
                } else {
                    free(receiveAndIntBound(pipe, ascii(first)));
                    free(receiveAndIntBound(pipe, ascii(second)));
                }
                assertEquals("", text(drainQueue(pipe.channelOutbound())));

                FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ByteBuf.EMPTY);
                response.setHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
                String wire = text(sendAndOutBound(pipe, response));
                assertTrue(wire.startsWith("HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\nHTTP/1.1 413 "), wire);
                assertFalse(pipe.channel().isClose());
                assertTrue(receiveAndIntBound(pipe, ascii("invalid-chunk-size\r\nGET /forbidden HTTP/1.1\r\nHost: localhost\r\n\r\n")).isEmpty());
                assertEquals("", text(drainQueue(pipe.channelOutbound())), "duplicate final response");
                assertTrue(pipe.channel().isClose());
                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }

    @Test
    public void closeWhileAnErrorWaitsReleasesOwnedInput() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = this.openPipe(neta);
            ByteBuf input = ascii("GET /first " + this.firstVersion + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n" + "POST /second HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n1\r\naX\r\n");

            try {
                free(receiveAndIntBound(pipe, input));
                assertEquals("", text(drainQueue(pipe.channelOutbound())));

                pipe.channel().closeNow();
                pipe.channel().close().get(3, TimeUnit.SECONDS);

                assertEquals(0, input.refCnt());
                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }

    private VirtualPipe openPipe(NetManager neta) throws Throwable {
        return openVirtualPipe(neta, ctx -> {
            ProtoConfig limits = new ProtoConfig();
            if (this.oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            ctx.addLast("http", limits, new HttpServerDuplex());
            ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator(16));
        }, VrtSoConfig.asServer());
    }

    private void verify(String second, int status, boolean closes) throws Throwable {
        this.verify(second, status, closes, 1, false);
    }

    private void verify(String second, int status, boolean closes, int earlierCount, boolean stagedFirst) throws Throwable {
        this.verify(second, status, closes, earlierCount, stagedFirst, false);
    }

    private void verify(String second, int status, boolean closes, int earlierCount, boolean stagedFirst, boolean inputClosed) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = this.openPipe(neta);
            List<HttpObject> received = new ArrayList<>();
            List<ByteBuf> inputs = new ArrayList<>();

            try {
                String first = "GET /first " + this.firstVersion + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n";
                for (int i = 1; i < earlierCount; i++) {
                    first += "GET /earlier-" + i + " HTTP/1.1\r\nHost: localhost\r\n\r\n";
                }
                String third = inputClosed ? "" : "GET /third HTTP/1.1\r\nHost: localhost\r\n\r\n";
                if (this.coalesced) {
                    inputs.add(ascii(first + second + third));
                    received.addAll(receiveAndIntBound(pipe, inputs.get(0)));
                } else {
                    inputs.add(ascii(first));
                    inputs.add(ascii(second + third));
                    received.addAll(receiveAndIntBound(pipe, inputs.get(0)));
                    received.addAll(receiveAndIntBound(pipe, inputs.get(1)));
                }
                if (inputClosed) {
                    pipe.channel().notifyInputClosed();
                }

                assertEquals(earlierCount, received.size(), "earlier complete request was lost");
                assertEquals("/first", ((HttpRequest) received.get(0)).uri());
                assertEquals("", text(drainQueue(pipe.channelOutbound())), "automatic rejection overtook the earlier response");
                assertFalse(pipe.channel().isClose(), "connection closed before the earlier response");

                free(received);
                received.clear();

                for (int i = 1; i < earlierCount; i++) {
                    FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ByteBuf.EMPTY);
                    response.setHeader(HttpHeaderNames.CONTENT_LENGTH, "0");

                    assertEquals("HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n", text(sendAndOutBound(pipe, response)));
                    assertFalse(pipe.channel().isClose());
                }

                String wire;
                if (stagedFirst) {
                    DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                    headers.setHeader(HttpHeaderNames.CONTENT_LENGTH, "5");
                    wire = text(sendAndOutBound(pipe, new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK), headers, new DefaultHttpContent(ascii("fir"))));
                    assertEquals("HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nfir", wire);

                    wire += text(sendAndOutBound(pipe, new DefaultLastHttpContent(ascii("st"))));
                } else {
                    FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ascii("first"));
                    response.setHeader(HttpHeaderNames.CONTENT_LENGTH, "5");
                    wire = text(sendAndOutBound(pipe, response));
                }
                String prefix = "HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\nfirst";
                assertTrue(wire.startsWith(prefix), wire);
                String rejection = wire.substring(prefix.length());
                String interim = "HTTP/1.1 100 Continue\r\n\r\n";
                if (rejection.startsWith(interim)) {
                    assertTrue(second.contains("Expect: 100-continue\r\n"), "unsolicited interim response");
                    // A bounded decoder may discover the malformed body only after the valid head's 100.
                    rejection = rejection.substring(interim.length());
                }

                assertTrue(rejection.startsWith("HTTP/1.1 " + status + " "), rejection);
                assertEquals(rejection.indexOf("HTTP/1.1"), rejection.lastIndexOf("HTTP/1.1"), rejection);
                assertEquals(closes, pipe.channel().isClose());

                received.addAll(drainQueue(pipe.channelInbound()));
                assertEquals(closes ? 0 : 1, received.size());
                if (!closes) {
                    assertEquals("/third", ((HttpRequest) received.get(0)).uri());
                }

                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                free(received);
                pipe.channel().closeNow();
                pipe.channel().close().get(3, TimeUnit.SECONDS);
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
                for (ByteBuf input : inputs) {
                    assertEquals(0, input.refCnt());
                }
            }
        });
    }
}
