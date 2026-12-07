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

public class HttpRequestAggregationTest extends AbstractHttpTest {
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
    public void testRequestAggregatorBuildsFullHttpRequest() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("req-decoder", new HttpRequestDecoder());
                ctx.addLastDecoder("req-agg", new HttpRequestAggregator());
            }, VrtSoConfig.asServer());

            List<HttpObject> messages = receiveAndIntBound(pipe,//
                    ascii("POST /request-only HTTP/1.1\r\n"),//
                    ascii("Host: example.com\r\n"),//
                    ascii("Content-Length: 9\r\n"),//
                    ascii("\r\n"),//
                    ascii("Wikipedia"));

            try {
                assertEquals(1, messages.size());
                FullHttpRequest fullRequest = (FullHttpRequest) messages.get(0);
                assertEquals("/request-only", fullRequest.uri());
                assertEquals("Wikipedia", utf8(fullRequest.content()));
                assertEquals("example.com", fullRequest.getString(HttpHeaderNames.HOST));
            } finally {
                free(messages);
            }
        });
    }

    @Test
    public void testAggregatorSeparatesInitialHeadersAndTrailers() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("req-decoder", new HttpRequestDecoder());
                ctx.addLastDecoder("req-agg", new HttpRequestAggregator());
            }, VrtSoConfig.asServer());

            List<HttpObject> messages = receiveAndIntBound(pipe,//
                    ascii("POST /upload HTTP/1.1\r\n"),//
                    ascii("Host: example.com\r\n"),//
                    ascii("Transfer-Encoding: chunked\r\n"),//
                    ascii("\r\n"),//
                    ascii("4\r\nWiki\r\n"),//
                    ascii("0\r\nX-Trail: done\r\n\r\n"));

            try {
                assertEquals(1, messages.size());
                FullHttpRequest fullRequest = (FullHttpRequest) messages.get(0);
                assertEquals("example.com", fullRequest.getString(HttpHeaderNames.HOST));
                assertNull(fullRequest.getString("X-Trail"));
                assertEquals("done", fullRequest.trailingHeaders().getString("X-Trail"));
                assertEquals("4", fullRequest.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertFalse(fullRequest.containsHeader(HttpHeaderNames.TRANSFER_ENCODING));
                assertEquals("Wiki", utf8(fullRequest.content()));
            } finally {
                free(messages);
            }
        });
    }

    @Test
    public void testRequestAggregatorTransparentModeWrapsInboundByteBuf() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("req-decoder", new HttpRequestDecoder());
                ctx.addLastDecoder("req-agg", new HttpRequestAggregator());
            }, VrtSoConfig.asServer());

            pipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(true));
            HttpContextImpl httpContext = pipe.channel().findProtoContext(HttpContextImpl.class);
            assertNotNull(httpContext);
            assertTrue(httpContext.isTransparentMode());

            List<HttpObject> res = receiveAndIntBound(pipe, ascii("raw-request-agg-frame"));
            try {
                assertEquals(1, res.size());
                assertInstanceOf(HttpByteBuf.class, res.get(0));
                assertEquals("raw-request-agg-frame", utf8(((HttpByteBuf) res.get(0)).content()));
            } finally {
                free(res);
            }
        });
    }

    @Test
    public void testRequestAggregatorDisableTransparentModeResumesHttpAggregation() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("req-decoder", new HttpRequestDecoder());
                ctx.addLastDecoder("req-agg", new HttpRequestAggregator());
            }, VrtSoConfig.asServer());

            pipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(true));
            pipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(false));
            HttpContextImpl httpContext = pipe.channel().findProtoContext(HttpContextImpl.class);
            assertNotNull(httpContext);
            assertFalse(httpContext.isTransparentMode());

            List<HttpObject> res = receiveAndIntBound(pipe, ascii("POST /resume HTTP/1.1\r\nHost: example.com\r\nContent-Length: 4\r\n\r\nWiki"));
            try {
                assertEquals(1, res.size());
                assertInstanceOf(FullHttpRequest.class, res.get(0));

                FullHttpRequest request = (FullHttpRequest) res.get(0);
                assertEquals(HttpMethod.POST, request.method());
                assertEquals("/resume", request.uri());
                assertEquals(HttpVersion.HTTP_1_1, request.protocolVersion());
                assertEquals("example.com", request.getString(HttpHeaderNames.HOST));
                assertEquals("4", request.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("Wiki", utf8(request.content()));
            } finally {
                free(res);
            }
        });
    }

    @Test
    public void testFullHttpRequestConstructorTransfersContentOwnership() {
        ByteBuf body = ascii("Wiki");
        DefaultHttpContent content = new DefaultHttpContent(body);
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upload"), new HttpHeaders[] { new DefaultHttpHeaders() }, content.transferContent());

        try {
            assertEquals(1, body.refCnt());

            content.release();

            assertEquals(1, body.refCnt());
            assertEquals("Wiki", text(request.content().retain()));
        } finally {
            request.release();
        }

        assertEquals(0, body.refCnt());
    }

    @Test
    public void testFullHttpRequestAppendTransfersContentOwnership() {
        ByteBuf body = ascii("Wiki");
        DefaultHttpContent content = new DefaultHttpContent(body);
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upload");

        try {
            request.appendContent(content);
            assertEquals(1, body.refCnt());

            content.release();

            assertEquals(1, body.refCnt());
            assertEquals("Wiki", text(request.content().retain()));
        } finally {
            request.release();
        }

        assertEquals(0, body.refCnt());
    }

    @Test
    public void testFullHttpRequestMergesHeaderBlocksInternally() {
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.addHeader("X-Head", "one");
        DefaultLastHttpHeaders trailers = new DefaultLastHttpHeaders();
        trailers.addHeader("X-Trail", "two");
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/merge"), new HttpHeaders[] { headers, trailers }, ByteBuf.EMPTY);
        try {
            assertEquals("one", request.getString("X-Head"));
            assertEquals("two", request.getString("X-Trail"));
        } finally {
            request.release();
        }
    }
}
