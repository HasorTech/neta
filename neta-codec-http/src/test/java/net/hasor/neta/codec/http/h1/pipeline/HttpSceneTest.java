/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h1.pipeline;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpSceneTest extends AbstractHttpTest {
    private final List<HttpHeaders> receivedHeaders = new ArrayList<>();

    @Override
    protected <T> List<T> receiveAndIntBound(VirtualPipe pipe, Object... messages) {
        return observeHeaders(super.receiveAndIntBound(pipe, messages));
    }

    @Override
    protected <T> List<T> receiveAndOutBound(VirtualPipe pipe, Object... messages) {
        return observeHeaders(super.receiveAndOutBound(pipe, messages));
    }

    private <T> List<T> observeHeaders(List<T> received) {
        for (T item : received) {
            if (item instanceof HttpHeaders) {
                this.receivedHeaders.add((HttpHeaders) item);
            }
        }
        return received;
    }

    @AfterEach
    public void verifyReleasedHeaders() {
        for (HttpHeaders headers : this.receivedHeaders) {
            assertEquals(0, headers.headerSize(), "test consumer must release complete HTTP messages");
        }
    }

    @Test
    public void testRequestDecoderFramingErrorStopsFurtherParsing() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("req-decoder", new HttpRequestDecoder());
            }, VrtSoConfig.asServer());

            List<HttpObject> broken = receiveAndIntBound(pipe, ascii("BROKEN-REQUEST\r\n"));
            assertTrue(broken.isEmpty());
            assertInstanceOf(HttpBadRequestException.class, pipe.channelInboundErrors().peek());

            List<HttpObject> recovered = receiveAndIntBound(pipe, ascii("GET /hello HTTP/1.1\r\nHost: example.com\r\n\r\n"));
            assertTrue(recovered.isEmpty());
        });
    }

    @Test
    public void testResponseDecoderFramingErrorStopsFurtherParsing() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("resp-decoder", new HttpResponseDecoder());
            }, VrtSoConfig.asClient());

            List<HttpObject> broken = receiveAndIntBound(pipe, ascii("BROKEN-RESPONSE\r\n"));
            assertTrue(broken.isEmpty());
            assertInstanceOf(HttpBadRequestException.class, pipe.channelInboundErrors().peek());

            List<HttpObject> recovered = receiveAndIntBound(pipe, ascii("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nWiki"));
            assertTrue(recovered.isEmpty());
        });
    }

    @Test
    public void testRequestAggregatorRejectsBadChunkedRequestAndCloses() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("req-decoder", new HttpRequestDecoder());
                ctx.addLastDecoder("req-agg", new HttpRequestAggregator());
            }, VrtSoConfig.asServer());

            List<HttpObject> res = receiveAndIntBound(pipe, ascii("POST /upload HTTP/1.1\r\nHost: example.com\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nWikiX\r\n0\r\n\r\n"));
            assertTrue(res.isEmpty());

            List<HttpObject> responses = receiveAndOutBound(pipe);
            try {
                assertEquals(1, responses.size());
                assertEquals(HttpStatus.BAD_REQUEST, ((FullHttpResponse) responses.get(0)).status());
                assertTrue(pipe.channel().isClose());
            } finally {
                free(responses);
            }
        });
    }

    @Test
    public void testResponseAggregatorOnErrorIgnoresResponseDecodeFailures() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("resp-decoder", new HttpResponseDecoder(4096, 16, 8192));
                ctx.addLastDecoder("aggregator", new HttpResponseAggregator());
            }, VrtSoConfig.asClient());

            List<HttpObject> res = receiveAndIntBound(pipe, //
                    ascii("HTTP/1.1 200 OK\r\n"),//
                    ascii("X-Long: 12345678901234567890\r\n"), //
                    ascii("\r\n"));
            assertTrue(res.isEmpty());
        });
    }

    @Test
    public void testRequestEncoderRejectsBrokenObjectStreamAndCloses() throws Throwable {
        assertBrokenObjectStreamRejected(true);
    }

    @Test
    public void testResponseEncoderRejectsBrokenObjectStreamAndCloses() throws Throwable {
        assertBrokenObjectStreamRejected(false);
    }

    private void assertBrokenObjectStreamRejected(boolean request) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastEncoder("encode", request ? new HttpRequestEncoder() : new HttpResponseEncoder()), request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
            HttpObject start = request ? new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upload") : new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
            free(sendAndOutBound(pipe, start));
            ByteBuf body = ascii("Wiki");
            try {
                pipe.channel().sendData(new Object[] { new DefaultTrailerHttpHeaders().addHeader("X-Trail", "done"), new DefaultHttpContent(body), new DefaultLastHttpContent(ByteBuf.EMPTY) }).get(3, TimeUnit.SECONDS);
            } catch (ExecutionException expected) {
                assertInstanceOf(HttpProtocolException.class, expected.getCause(), expected.toString());
            }

            assertTrue(pipe.channelOutboundErrors().stream().anyMatch(e -> e instanceof HttpProtocolException), pipe.channelOutboundErrors().toString());
            assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000));

            pipe.channel().closeNow();
            List<ByteBuf> output = drainQueue(pipe.channelOutbound());
            try {
                assertTrue(output.isEmpty(), "invalid trailer or following body reached the wire");
                assertEquals(0, body.refCnt());
            } finally {
                free(output);
            }
        });
    }

    @Test
    public void testRequestAggregatorAutoRepliesContinueForSupportedExpectation() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("req-decoder", new HttpRequestDecoder());
                ctx.addLastDecoder("req-agg", new HttpRequestAggregator(16));
            }, VrtSoConfig.asServer());

            // expect: 100-continue
            List<HttpObject> outbound = receiveAndOutBound(pipe, ascii("POST /upload HTTP/1.1\r\nHost: example.com\r\nExpect: 100-continue\r\nContent-Length: 4\r\n\r\n"));

            try {
                assertEquals(1, outbound.size());
                assertInstanceOf(FullHttpResponse.class, outbound.get(0));
                FullHttpResponse response = (FullHttpResponse) outbound.get(0);
                assertEquals(HttpStatus.CONTINUE, response.status());
                assertEquals(HttpVersion.HTTP_1_1, response.protocolVersion());
                assertNull(response.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertNull(response.getString(HttpHeaderNames.TRANSFER_ENCODING));
                assertEquals("", utf8(response.content()));

            } finally {
                free(outbound);
            }

            List<HttpObject> inbound = receiveAndIntBound(pipe, ascii("Wiki"));
            try {
                assertEquals(1, inbound.size());
                assertInstanceOf(FullHttpRequest.class, inbound.get(0));
                FullHttpRequest request = (FullHttpRequest) inbound.get(0);
                assertEquals(HttpMethod.POST, request.method());
                assertEquals("/upload", request.uri());
                assertEquals("example.com", request.getString(HttpHeaderNames.HOST));
                assertEquals("4", request.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("Wiki", utf8(request.content()));
            } finally {
                free(inbound);
            }
        });
    }

    @Test
    public void testRequestAggregatorAutoRepliesExpectationFailedForUnsupportedExpectation() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("req-decoder", new HttpRequestDecoder());
                ctx.addLastDecoder("req-agg", new HttpRequestAggregator(16));
            }, VrtSoConfig.asServer());

            //
            List<HttpObject> outbound = receiveAndOutBound(pipe, ascii("POST /upload HTTP/1.1\r\nHost: example.com\r\nExpect: custom-check\r\nContent-Length: 4\r\n\r\nWiki"));

            try {
                assertEquals(1, outbound.size());
                assertInstanceOf(FullHttpResponse.class, outbound.get(0));
                FullHttpResponse response = (FullHttpResponse) outbound.get(0);
                assertEquals(HttpStatus.EXPECTATION_FAILED, response.status());
                assertEquals("0", response.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("", utf8(response.content()));
            } finally {
                free(outbound);
            }

            List<HttpObject> inbound = receiveAndIntBound(pipe);
            assertTrue(inbound.isEmpty());
        });
    }

    @Test
    public void testRequestAggregatorAutoRepliesRequestEntityTooLargeWhenHeadersDeclareOversizeBody() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("req-decoder", new HttpRequestDecoder());
                ctx.addLastDecoder("req-agg", new HttpRequestAggregator(2));
            }, VrtSoConfig.asServer());

            List<HttpObject> outbound = receiveAndOutBound(pipe, ascii("POST /upload HTTP/1.1\r\nHost: example.com\r\nContent-Length: 4\r\n\r\nWiki"));

            try {
                assertEquals(1, outbound.size());
                assertInstanceOf(FullHttpResponse.class, outbound.get(0));
                FullHttpResponse response = (FullHttpResponse) outbound.get(0);
                assertEquals(HttpStatus.REQUEST_ENTITY_TOO_LARGE, response.status());
                assertEquals("0", response.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("", utf8(response.content()));
            } finally {
                free(outbound);
            }

            List<HttpObject> inbound = receiveAndIntBound(pipe);
            assertTrue(inbound.isEmpty());
        });
    }
}
