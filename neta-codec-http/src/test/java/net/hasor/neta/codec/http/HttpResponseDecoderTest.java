/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpResponseDecoderTest extends AbstractHttpTest {
    private final List<HttpHeaders> receivedHeaders = new ArrayList<>();

    @Override
    protected <T> List<T> receiveAndIntBound(VirtualPipe pipe, Object... messages) {
        List<T> result = super.receiveAndIntBound(pipe, messages);
        for (T message : result) {
            if (message instanceof HttpHeaders) {
                this.receivedHeaders.add((HttpHeaders) message);
            }
        }

        return result;
    }

    @AfterEach
    public void verifyReleasedHeaders() {
        for (HttpHeaders headers : this.receivedHeaders) {
            assertEquals(0, headers.headerSize(), "test consumer must release decoded headers and trailers");
        }
    }

    @Test
    public void testEmptyHeaderAndTrailerRetainTheirNames() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLastDecoder("resp-decoder", new HttpResponseDecoder()), VrtSoConfig.asClient());
            List<HttpObject> messages = receiveAndIntBound(pipe, ascii("HTTP/1.1 200 OK\r\nX-Empty:\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX-Trailer:\r\n\r\n"));

            try {
                assertEquals(4, messages.size());
                HttpHeaders headers = (HttpHeaders) messages.get(1);
                HttpHeaders trailers = (HttpHeaders) messages.get(2);
                assertTrue(headers.headerNames().contains("X-Empty"));
                assertEquals("", headers.getString("X-Empty"));
                assertTrue(trailers.headerNames().contains("X-Trailer"));
                assertEquals("", trailers.getString("X-Trailer"));
            } finally {
                free(messages);
            }
        });
    }

    @Test
    public void testResponseDecoderEmitsFixedLengthBody() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("resp-decoder", new HttpResponseDecoder());
            }, VrtSoConfig.asClient());

            List<HttpObject> res = receiveAndIntBound(pipe, ascii("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nWiki"));

            try {
                assertEquals(3, res.size());
                assertEquals(200, ((HttpResponse) res.get(0)).status().code());
                assertEquals("4", ((HttpHeaders) res.get(1)).getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("Wiki", utf8(((HttpContent) res.get(2)).content()));
                assertEquals(HttpVersion.HTTP_1_1, pipe.channel().findProtoContext(HttpVersion.class));
                assertEquals(HttpScope.CONNECTION, pipe.channel().findProtoContext(HttpScope.class));
            } finally {
                free(res);
            }
        });
    }

    @Test
    public void testResponseDecoderEmitsSeparatedHeadersAndTrailers() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("resp-decoder", new HttpResponseDecoder());
            }, VrtSoConfig.asClient());

            List<HttpObject> messages = receiveAndIntBound(pipe, ascii("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nServer: demo\r\n\r\n4\r\nWiki\r\n5\r\npedia\r\n0\r\nX-Trail: done\r\n\r\n"));

            try {
                assertEquals(6, messages.size());
                assertEquals(200, ((HttpResponse) messages.get(0)).status().code());
                assertEquals("chunked", ((HttpHeaders) messages.get(1)).getString(HttpHeaderNames.TRANSFER_ENCODING));
                assertEquals("demo", ((HttpHeaders) messages.get(1)).getString("Server"));
                assertEquals("Wiki", utf8(((HttpContent) messages.get(2)).content()));
                assertEquals("pedia", utf8(((HttpContent) messages.get(3)).content()));
                assertEquals("done", ((HttpHeaders) messages.get(4)).getString("X-Trail"));
            } finally {
                free(messages);
            }
        });
    }

    @Test
    public void testResponseDecoderParsesFragmentedStatusHeadersAndTrailers() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("resp-decoder", new HttpResponseDecoder());
            }, VrtSoConfig.asClient());

            List<HttpObject> messages = receiveAndIntBound(pipe, ascii("HTTP/1.1 20"), ascii("0 OK\r\nTrans"), ascii("fer-Encoding: chu"), ascii("nked\r\nServer: demo\r"), ascii("\n\r\n4\r\nWiki\r\n0\r\nX-Trai"), ascii("l: done\r\n\r\n"));

            try {
                assertEquals(5, messages.size());
                assertEquals(HttpStatus.OK, ((HttpResponse) messages.get(0)).status());
                assertEquals("chunked", ((HttpHeaders) messages.get(1)).getString(HttpHeaderNames.TRANSFER_ENCODING));
                assertEquals("demo", ((HttpHeaders) messages.get(1)).getString(HttpHeaderNames.SERVER));
                assertEquals("Wiki", utf8(((HttpContent) messages.get(2)).content()));
                assertEquals("done", ((HttpHeaders) messages.get(3)).getString("X-Trail"));
                assertInstanceOf(LastHttpContent.class, messages.get(4));
            } finally {
                free(messages);
            }
        });
    }

    @Test
    public void testResponseDecoderDoesNotConsumePartialHeaderLine() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("resp-decoder", new HttpResponseDecoder());
            }, VrtSoConfig.asClient());

            List<HttpObject> batch1 = receiveAndIntBound(pipe, ascii("HTTP/1.1 200 OK\r\nServer: demo\r\nX-Desc: hel"));

            try {
                assertEquals(2, batch1.size());
                assertEquals(HttpStatus.OK, ((HttpResponse) batch1.get(0)).status());
                assertEquals("demo", ((HttpHeaders) batch1.get(1)).getString(HttpHeaderNames.SERVER));
            } finally {
                free(batch1);
            }

            List<HttpObject> batch2 = receiveAndIntBound(pipe, ascii("lo\r\nContent-Length: 0\r\n\r\n"));
            try {
                assertEquals(2, batch2.size());
                HttpHeaders headers = (HttpHeaders) batch2.get(0);
                assertEquals("hello", headers.getString("X-Desc"));
                assertEquals("0", headers.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertInstanceOf(LastHttpContent.class, batch2.get(1));
            } finally {
                free(batch2);
            }
        });
    }

    @Test
    public void testResponseDecoderDoesNotConsumePartialHeaderLineWithoutCrLf() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("resp-decoder", new HttpResponseDecoder());
            }, VrtSoConfig.asClient());

            List<HttpObject> batch1 = receiveAndIntBound(pipe, ascii("HTTP/1.1 200 OK\r\nX-Desc: hello"));

            try {
                assertEquals(1, batch1.size());
                assertEquals(HttpStatus.OK, ((HttpResponse) batch1.get(0)).status());
            } finally {
                free(batch1);
            }

            List<HttpObject> batch2 = receiveAndIntBound(pipe, ascii("\r\nContent-Length: 0\r\n\r\n"));
            try {
                assertEquals(2, batch2.size());
                HttpHeaders headers = (HttpHeaders) batch2.get(0);
                assertEquals("hello", headers.getString("X-Desc"));
                assertEquals("0", headers.getString(HttpHeaderNames.CONTENT_LENGTH));
                assertInstanceOf(LastHttpContent.class, batch2.get(1));
            } finally {
                free(batch2);
            }
        });
    }

    @Test
    public void closingResponseRemainsReadableAfterPublishingItsHeaders() throws Throwable {
        autoCloseNeta(neta -> {
            for (boolean closeOutputAfterResponse : new boolean[] { true, false }) {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                    ctx.addLast("http", new HttpClientDuplex(closeOutputAfterResponse));
                }, VrtSoConfig.asClient());
                HttpContext http = pipe.channel().findProtoContext(HttpContext.class);

                try {
                    FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upload");
                    request.setHeader(HttpHeaderNames.HOST, "example.test");
                    free(sendAndOutBound(pipe, request));

                    List<HttpObject> first = receiveAndIntBound(pipe, ascii("HTTP/1.1 413 Content Too Large\r\n"));
                    try {
                        assertEquals(1, first.size());
                        assertEquals(413, assertInstanceOf(HttpResponse.class, first.get(0)).status().code());
                        assertFalse(http.isClosingAfterResponse());
                    } finally {
                        free(first);
                    }

                    List<HttpObject> second = receiveAndIntBound(pipe, ascii("Connection: close\r\nContent-Length: 3\r\n\r\n"));
                    try {
                        assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                        assertEquals(1, second.size());
                        assertInstanceOf(LastHttpHeaders.class, second.get(0));
                        assertTrue(http.isClosingAfterResponse());
                    } finally {
                        free(second);
                    }
                    List<HttpObject> body = receiveAndIntBound(pipe, ascii("bye"));
                    try {
                        assertEquals(1, body.size());
                        assertEquals("bye", utf8(assertInstanceOf(LastHttpContent.class, body.get(0)).content()));
                    } finally {
                        free(body);
                    }
                } finally {
                    pipe.channel().closeNow();
                }
            }
        });
    }

    @Test
    public void testResponseDecoderPreservesOriginalHeaderNames() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("resp-decoder", new HttpResponseDecoder());
            }, VrtSoConfig.asClient());

            List<HttpObject> batch = receiveAndIntBound(pipe, ascii("HTTP/1.1 200 OK\r\nX-Custom-Header: demo\r\nContent-Length: 0\r\n\r\n"));

            try {
                HttpHeaders headers = (HttpHeaders) batch.get(1);
                assertTrue(headers.headerNames().contains("X-Custom-Header"));
                assertEquals("demo", headers.getString("x-custom-header"));
            } finally {
                free(batch);
            }
        });
    }

    @Test
    public void testResponseDecoderTransparentModeWrapsInboundByteBuf() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("resp-decoder", new HttpResponseDecoder());
            }, VrtSoConfig.asClient());

            pipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(true, 23));
            HttpContextImpl httpContext = pipe.channel().findProtoContext(HttpContextImpl.class);
            assertNotNull(httpContext);
            assertTrue(httpContext.isTransparentMode());
            assertEquals(23, httpContext.transparentStreamId());

            List<HttpObject> res = receiveAndIntBound(pipe, ascii("raw-response-frame"));
            try {
                assertEquals(1, res.size());
                assertInstanceOf(HttpByteBuf.class, res.get(0));
                assertEquals("raw-response-frame", utf8(((HttpByteBuf) res.get(0)).content()));
                assertEquals(23, res.get(0).streamId());
            } finally {
                free(res);
            }
        });
    }

    @Test
    public void testResponseDecoderDisableTransparentModeResumesHttpParsing() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("resp-decoder", new HttpResponseDecoder());
            }, VrtSoConfig.asClient());

            pipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(true));
            pipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(false));
            HttpContextImpl httpContext = pipe.channel().findProtoContext(HttpContextImpl.class);
            assertNotNull(httpContext);
            assertFalse(httpContext.isTransparentMode());

            List<HttpObject> res = receiveAndIntBound(pipe, ascii("HTTP/1.1 202 Accepted\r\nContent-Length: 2\r\nServer: demo\r\n\r\n{}"));
            try {
                assertEquals(3, res.size());
                assertInstanceOf(HttpResponse.class, res.get(0));
                assertInstanceOf(LastHttpHeaders.class, res.get(1));
                assertInstanceOf(LastHttpContent.class, res.get(2));
                assertEquals(HttpStatus.ACCEPTED, ((HttpResponse) res.get(0)).status());
                assertEquals(HttpVersion.HTTP_1_1, ((HttpResponse) res.get(0)).protocolVersion());
                assertEquals("2", ((HttpHeaders) res.get(1)).getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("demo", ((HttpHeaders) res.get(1)).getString("Server"));
                assertEquals(2, ((HttpHeaders) res.get(1)).headerSize());
                assertEquals("{}", utf8(((HttpContent) res.get(2)).content()));
            } finally {
                free(res);
            }
        });
    }
}
