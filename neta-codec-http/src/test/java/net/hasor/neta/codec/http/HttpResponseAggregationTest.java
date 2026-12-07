/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpResponseAggregationTest extends AbstractHttpTest {
    private long activeAllocations;

    @BeforeEach
    public void captureAllocations() {
        this.activeAllocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
    }

    @AfterEach
    public void verifyReleasedAllocations() {
        assertEquals(this.activeAllocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "test-owned HTTP objects must be released");
    }

    @Test
    public void testResponseAggregatorBuildsFullHttpResponse() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("resp-decoder", new HttpResponseDecoder());
                ctx.addLastDecoder("response-aggregator", new HttpResponseAggregator());
            }, VrtSoConfig.asClient());

            List<HttpObject> res = receiveAndIntBound(pipe,//
                    ascii("HTTP/1.1 200 OK\r\n"),//
                    ascii("Content-Type: text/plain\r\n"),//
                    ascii("Content-Length: 11\r\n"),//
                    ascii("\r\n"),//
                    ascii("hello world"));

            try {
                assertEquals(1, res.size());
                FullHttpResponse fullResponse = (FullHttpResponse) res.get(0);
                assertEquals(HttpStatus.OK, fullResponse.status());
                assertEquals("hello world", utf8(fullResponse.content()));
                assertEquals("text/plain", fullResponse.getString(HttpHeaderNames.CONTENT_TYPE));
            } finally {
                free(res);
            }
        });
    }

    @Test
    public void testResponseAggregatorTransparentModeWrapsInboundByteBuf() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("resp-decoder", new HttpResponseDecoder());
                ctx.addLastDecoder("response-aggregator", new HttpResponseAggregator());
            }, VrtSoConfig.asClient());

            pipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(true));
            HttpContextImpl httpContext = pipe.channel().findProtoContext(HttpContextImpl.class);
            assertNotNull(httpContext);
            assertTrue(httpContext.isTransparentMode());

            List<HttpObject> res = receiveAndIntBound(pipe, ascii("raw-response-agg-frame"));
            try {
                assertEquals(1, res.size());
                assertInstanceOf(HttpByteBuf.class, res.get(0));
                assertEquals("raw-response-agg-frame", utf8(((HttpByteBuf) res.get(0)).content()));
            } finally {
                free(res);
            }
        });
    }

    @Test
    public void testResponseAggregatorDisableTransparentModeResumesHttpAggregation() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("resp-decoder", new HttpResponseDecoder());
                ctx.addLastDecoder("response-aggregator", new HttpResponseAggregator());
            }, VrtSoConfig.asClient());

            pipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(true));
            pipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(false));
            HttpContextImpl httpContext = pipe.channel().findProtoContext(HttpContextImpl.class);
            assertNotNull(httpContext);
            assertFalse(httpContext.isTransparentMode());

            List<HttpObject> res = receiveAndIntBound(pipe, ascii("HTTP/1.1 202 Accepted\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{}"));
            try {
                assertEquals(1, res.size());
                assertInstanceOf(FullHttpResponse.class, res.get(0));

                FullHttpResponse response = (FullHttpResponse) res.get(0);
                assertEquals(HttpStatus.ACCEPTED, response.status());
                assertEquals(HttpVersion.HTTP_1_1, response.protocolVersion());
                assertEquals("application/json", response.getString(HttpHeaderNames.CONTENT_TYPE));
                assertEquals("2", response.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("{}", utf8(response.content()));
            } finally {
                free(res);
            }
        });
    }

    @Test
    public void testFullHttpResponseConstructorTransfersContentOwnership() {
        ByteBuf body = ascii("done");
        DefaultHttpContent content = new DefaultHttpContent(body);
        DefaultFullHttpResponse response = new DefaultFullHttpResponse(new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK), content.transferContent(), new DefaultHttpHeaders());

        try {
            assertEquals(1, body.refCnt());

            content.release();

            assertEquals(1, body.refCnt());
            assertEquals("done", text(response.content().retain()));
        } finally {
            response.release();
        }

        assertEquals(0, body.refCnt());
    }

    @Test
    public void testFullHttpResponseAppendTransfersContentOwnership() {
        ByteBuf body = ascii("done");
        DefaultHttpContent content = new DefaultHttpContent(body);
        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);

        try {
            response.appendContent(content);
            assertEquals(1, body.refCnt());

            content.release();

            assertEquals(1, body.refCnt());
            assertEquals("done", text(response.content().retain()));
        } finally {
            response.release();
        }

        assertEquals(0, body.refCnt());
    }

    @Test
    public void testFullHttpResponseMergesHeaderBlocksInternally() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.addHeader("X-Head", "one");
        DefaultLastHttpHeaders trailers = new DefaultLastHttpHeaders();
        trailers.addHeader("X-Trail", "two");
        DefaultFullHttpResponse response = new DefaultFullHttpResponse(new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK), ByteBuf.EMPTY, headers, trailers);
        try {
            assertEquals("one", response.getString("X-Head"));
            assertEquals("two", response.getString("X-Trail"));
        } finally {
            response.release();
        }
    }
}
