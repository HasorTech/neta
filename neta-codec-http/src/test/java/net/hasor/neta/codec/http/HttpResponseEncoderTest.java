/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.util.List;
import net.hasor.cobble.ref.Tuple;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpResponseEncoderTest extends AbstractHttpTest {
    @Test
    public void testResponseEncoderSupportsSeparatedHeadersAndTrailers() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("resp-encoder", new HttpResponseEncoder());
            }, VrtSoConfig.asClient());

            List<ByteBuf> parts = sendAndOutBound(pipe,//
                    new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK),//
                    joinHeaders(DefaultLastHttpHeaders.class,//
                            Tuple.of("Server", "demo"), Tuple.of("Transfer-Encoding", HttpHeaderValues.CHUNKED)),//
                    new DefaultHttpContent(ascii("Wiki")),//
                    joinHeaders(DefaultTrailerHttpHeaders.class, Tuple.of("X-Trail", "done")),//
                    new DefaultLastHttpContent(ByteBuf.EMPTY));
            assertEquals("HTTP/1.1 200 OK\r\nServer: demo\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nWiki\r\n0\r\nX-Trail: done\r\n\r\n", text(parts));
        });
    }

    @Test
    public void testResponseEncoderSupportsFullHttpResponseFixedLength() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("resp-encoder", new HttpResponseEncoder());
            }, VrtSoConfig.asClient());

            DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ascii("Wiki"));
            response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "4");

            List<ByteBuf> parts = sendAndOutBound(pipe, response);
            assertEquals(2, parts.size());
            assertEquals("HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\nWiki", text(parts));
        });
    }

    @Test
    public void testResponseEncoderSupportsFullHttpResponseChunked() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("resp-encoder", new HttpResponseEncoder());
            }, VrtSoConfig.asClient());

            DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ascii("Wiki"));
            response.addHeader(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);

            List<ByteBuf> parts = sendAndOutBound(pipe, response);
            assertEquals(5, parts.size());
            assertEquals("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n4\r\nWiki\r\n0\r\n\r\n", text(parts));
        });
    }

    @Test
    public void testResponseFullObjectDelegatesAppendHeaders() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("resp-encoder", new HttpResponseEncoder());
            }, VrtSoConfig.asClient());

            DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
            response.appendHeaders(joinHeaders(DefaultLastHttpHeaders.class, Tuple.of("X-Response", "resp")));

            List<ByteBuf> parts = sendAndOutBound(pipe, response);
            assertEquals("HTTP/1.1 200 OK\r\nX-Response: resp\r\nconnection: close\r\n\r\n", text(parts));
            assertTrue(pipe.channel().isClose());
        });
    }

    @Test
    public void testResponseEncoderStreamsChunkBodyZeroCopy() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("resp-encoder", new HttpResponseEncoder());
            }, VrtSoConfig.asClient());

            ByteBuf body = ascii("Wiki");
            DefaultHttpContent content = new DefaultHttpContent(body);
            List<ByteBuf> outbound = sendAndOutBound(pipe,//
                    new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK),//
                    new DefaultLastHttpHeaders().addHeader(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED),//
                    content,//
                    new DefaultLastHttpContent(ByteBuf.EMPTY));
            assertSame(body, outbound.get(3));
            assertNull(content.content());
            assertEquals(1, body.refCnt());
            assertEquals("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n4\r\nWiki\r\n0\r\n\r\n", text(outbound));
        });
    }

    @Test
    public void testResponseEncoderStreamsFixedLengthBodyZeroCopy() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("resp-encoder", new HttpResponseEncoder());
            }, VrtSoConfig.asClient());

            DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, "4");
            ByteBuf body = ascii("Wiki");
            DefaultHttpContent content = new DefaultHttpContent(body);

            List<ByteBuf> outbound = sendAndOutBound(pipe, response, headers, content, new DefaultLastHttpContent(ByteBuf.EMPTY));
            assertSame(body, outbound.get(2));
            assertNull(content.content());
            assertEquals(1, body.refCnt());
            assertEquals("HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\nWiki", text(outbound));
        });
    }

    @Test
    public void testResponseEncoderTransparentModePassesRawByteBuf() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("resp-encoder", new HttpResponseEncoder());
            }, VrtSoConfig.asClient());

            HttpContextImpl httpContext = pipe.channel().findProtoContext(HttpContextImpl.class);
            assertNotNull(httpContext);
            assertTrue(httpContext.switchTransparentMode(true));
            assertTrue(httpContext.isTransparentMode());

            ByteBuf payload = ascii("raw-response-outbound");
            DefaultHttpByteBuf source = new DefaultHttpByteBuf(payload);
            List<ByteBuf> outbound = sendAndOutBound(pipe, source);
            assertSame(payload, outbound.get(0));
            assertNull(source.content());
            assertEquals(1, payload.refCnt());
            assertEquals("raw-response-outbound", text(outbound));
        });
    }

    @Test
    public void testResponseEncoderDisableTransparentModeResumesHttpEncoding() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastEncoder("resp-encoder", new HttpResponseEncoder());
            }, VrtSoConfig.asClient());

            HttpContextImpl httpContext = pipe.channel().findProtoContext(HttpContextImpl.class);
            assertNotNull(httpContext);
            assertTrue(httpContext.switchTransparentMode(true));
            assertTrue(httpContext.switchTransparentMode(false));
            assertFalse(httpContext.isTransparentMode());

            List<ByteBuf> parts = sendAndOutBound(pipe,//
                    new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.ACCEPTED),//
                    joinHeaders(DefaultLastHttpHeaders.class,//
                            Tuple.of(HttpHeaderNames.CONTENT_TYPE, "application/json"),//
                            Tuple.of(HttpHeaderNames.CONTENT_LENGTH, "2")),//
                    new DefaultLastHttpContent(ascii("{}")));

            assertEquals(3, parts.size());
            assertEquals("HTTP/1.1 202 Accepted\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}", text(parts));
        });
    }

}
