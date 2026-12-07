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
import net.hasor.cobble.ref.Tuple;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpRoleDuplexeTest extends AbstractHttpTest {
    private final List<HttpHeaders> receivedHeaders = new ArrayList<>();

    @Override
    protected <T> List<T> receiveAndIntBound(VirtualPipe pipe, Object... messages) {
        List<T> received = super.receiveAndIntBound(pipe, messages);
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
            assertEquals(0, headers.headerSize(), "test consumer must release decoded headers");
        }
    }

    @Test
    public void testServerDuplexeDecodesInboundRequests() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("server-http", new HttpServerDuplex());
            }, VrtSoConfig.asServer());

            List<HttpObject> messages = receiveAndIntBound(pipe, ascii("GET /server HTTP/1.1\r\nHost: example.com\r\n\r\n"));

            try {

                assertEquals(3, messages.size());
                assertInstanceOf(HttpRequest.class, messages.get(0));
                assertEquals(HttpMethod.GET, ((HttpRequest) messages.get(0)).method());
                assertEquals("/server", ((HttpRequest) messages.get(0)).uri());
                assertEquals("example.com", ((HttpHeaders) messages.get(1)).getString(HttpHeaderNames.HOST));
            } finally {
                free(messages);
            }
        });
    }

    @Test
    public void testServerDuplexeEncodesOutboundResponses() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("server-http", new HttpServerDuplex());
            }, VrtSoConfig.asServer());

            List<ByteBuf> parts = sendAndOutBound(pipe, //
                    new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.CREATED), //
                    joinHeaders(DefaultLastHttpHeaders.class, //
                            Tuple.of(HttpHeaderNames.CONTENT_TYPE, "text/plain"),//
                            Tuple.of(HttpHeaderNames.CONTENT_LENGTH, "7")), //
                    new DefaultLastHttpContent(ascii("created")));

            assertEquals("HTTP/1.1 201 Created\r\ncontent-type: text/plain\r\ncontent-length: 7\r\n\r\ncreated", text(parts));
        });
    }

    @Test
    public void testServerRoleDuplexeTransparentModeWrapsRawFrames() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe serverPipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("server-http", new HttpServerDuplex());
            }, VrtSoConfig.asServer());

            serverPipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(true, 31));
            HttpContextImpl serverContext = serverPipe.channel().findProtoContext(HttpContextImpl.class);
            assertNotNull(serverContext);
            assertTrue(serverContext.isTransparentMode());
            assertEquals(31, serverContext.transparentStreamId());

            List<HttpObject> serverInbound = receiveAndIntBound(serverPipe, ascii("server-raw-in"));
            assertEquals(1, serverInbound.size());
            assertInstanceOf(HttpByteBuf.class, serverInbound.get(0));
            assertEquals("server-raw-in", text(((HttpByteBuf) serverInbound.get(0)).content()));
            assertEquals(31, serverInbound.get(0).streamId());

            DefaultHttpByteBuf serverSource = new DefaultHttpByteBuf(ascii("server-raw-out"));
            List<ByteBuf> serverOutbound = sendAndOutBound(serverPipe, serverSource);
            assertEquals(1, serverOutbound.size());
            assertEquals("server-raw-out", text(serverOutbound));
        });
    }

    @Test
    public void testServerRoleDuplexeDisableTransparentModeResumesRequestDecoding() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe serverPipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("server-http", new HttpServerDuplex());
            }, VrtSoConfig.asServer());

            serverPipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(true));
            serverPipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(false));
            HttpContextImpl serverContext = serverPipe.channel().findProtoContext(HttpContextImpl.class);
            assertNotNull(serverContext);
            assertFalse(serverContext.isTransparentMode());

            List<HttpObject> serverInbound = receiveAndIntBound(serverPipe, ascii("GET /server-resume HTTP/1.1\r\nHost: example.com\r\n\r\n"));
            try {
                assertEquals(3, serverInbound.size());
                assertInstanceOf(HttpRequest.class, serverInbound.get(0));
                assertEquals(HttpMethod.GET, ((HttpRequest) serverInbound.get(0)).method());
                assertEquals("/server-resume", ((HttpRequest) serverInbound.get(0)).uri());
                assertEquals("example.com", ((HttpHeaders) serverInbound.get(1)).getString(HttpHeaderNames.HOST));
                assertInstanceOf(LastHttpContent.class, serverInbound.get(2));
            } finally {
                free(serverInbound);
            }
        });
    }

    @Test
    public void testServerRoleDuplexeDisableTransparentModeResumesResponseEncoding() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe serverPipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("server-http", new HttpServerDuplex());
            }, VrtSoConfig.asServer());

            serverPipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(true));
            serverPipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(false));
            HttpContextImpl serverContext = serverPipe.channel().findProtoContext(HttpContextImpl.class);
            assertNotNull(serverContext);
            assertFalse(serverContext.isTransparentMode());

            List<ByteBuf> serverOutbound = sendAndOutBound(serverPipe, new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.CREATED), joinHeaders(DefaultLastHttpHeaders.class, Tuple.of(HttpHeaderNames.CONTENT_TYPE, "text/plain"), Tuple.of(HttpHeaderNames.CONTENT_LENGTH, "7")), new DefaultLastHttpContent(ascii("created")));
            assertEquals(3, serverOutbound.size());
            assertEquals("HTTP/1.1 201 Created\r\ncontent-type: text/plain\r\ncontent-length: 7\r\n\r\ncreated", text(serverOutbound));
        });
    }

    //

    @Test
    public void testClientDuplexeDecodesInboundResponses() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("client-http", new HttpClientDuplex());
            }, VrtSoConfig.asClient());

            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/client", ByteBuf.EMPTY);
            request.addHeader(HttpHeaderNames.HOST, "example.com");
            List<ByteBuf> sent = sendAndOutBound(pipe, request);
            assertFalse(sent.isEmpty());
            assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());

            free(sent);
            List<HttpObject> messages = receiveAndIntBound(pipe, ascii("HTTP/1.1 202 Accepted\r\nContent-Length: 2\r\n\r\n{}"));
            try {

                assertEquals(3, messages.size());
                assertInstanceOf(HttpResponse.class, messages.get(0));
                assertEquals(HttpStatus.ACCEPTED, ((HttpResponse) messages.get(0)).status());
                assertEquals("2", ((HttpHeaders) messages.get(1)).getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("{}", utf8(((HttpContent) messages.get(2)).content()));
            } finally {
                free(messages);
            }
        });
    }

    @Test
    public void testClientDuplexeEncodesOutboundRequests() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("client-http", new HttpClientDuplex());
            }, VrtSoConfig.asClient());

            List<ByteBuf> parts = sendAndOutBound(pipe,//
                    new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/client"),//
                    joinHeaders(DefaultLastHttpHeaders.class, //
                            Tuple.of(HttpHeaderNames.HOST, "example.com"),//
                            Tuple.of(HttpHeaderNames.CONTENT_TYPE, "application/json"),//
                            Tuple.of(HttpHeaderNames.CONTENT_LENGTH, "2")), //
                    new DefaultLastHttpContent(ascii("{}")));

            assertEquals("POST /client HTTP/1.1\r\nhost: example.com\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}", text(parts));
        });
    }

    @Test
    public void testClientRoleDuplexeTransparentModeWrapsRawFrames() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe clientPipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("client-http", new HttpClientDuplex());
            }, VrtSoConfig.asClient());

            clientPipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(true));
            HttpContextImpl clientContext = clientPipe.channel().findProtoContext(HttpContextImpl.class);
            assertNotNull(clientContext);
            assertTrue(clientContext.isTransparentMode());

            List<HttpObject> clientInbound = receiveAndIntBound(clientPipe, ascii("client-raw-in"));
            assertEquals(1, clientInbound.size());
            assertInstanceOf(HttpByteBuf.class, clientInbound.get(0));
            assertEquals("client-raw-in", text(((HttpByteBuf) clientInbound.get(0)).content()));

            DefaultHttpByteBuf clientSource = new DefaultHttpByteBuf(ascii("client-raw-out"));
            List<ByteBuf> clientOutbound = sendAndOutBound(clientPipe, clientSource);
            assertEquals(1, clientOutbound.size());
            assertEquals("client-raw-out", text(clientOutbound));
            assertNull(clientSource.content());
        });
    }

    @Test
    public void testClientRoleDuplexeDisableTransparentModeResumesResponseDecoding() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe clientPipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("client-http", new HttpClientDuplex());
            }, VrtSoConfig.asClient());

            clientPipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(true));
            clientPipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(false));
            HttpContextImpl clientContext = clientPipe.channel().findProtoContext(HttpContextImpl.class);
            assertNotNull(clientContext);
            assertFalse(clientContext.isTransparentMode());

            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/client-resume", ByteBuf.EMPTY);
            request.addHeader(HttpHeaderNames.HOST, "example.com");
            List<ByteBuf> sent = sendAndOutBound(clientPipe, request);
            assertFalse(sent.isEmpty());
            assertTrue(clientPipe.channelOutboundErrors().isEmpty(), clientPipe.channelOutboundErrors().toString());

            free(sent);
            List<HttpObject> clientInbound = receiveAndIntBound(clientPipe, ascii("HTTP/1.1 202 Accepted\r\nContent-Length: 2\r\n\r\n{}"));
            try {
                assertEquals(3, clientInbound.size());
                assertInstanceOf(HttpResponse.class, clientInbound.get(0));
                assertEquals(HttpStatus.ACCEPTED, ((HttpResponse) clientInbound.get(0)).status());
                assertEquals("2", ((HttpHeaders) clientInbound.get(1)).getString(HttpHeaderNames.CONTENT_LENGTH));
                assertEquals("{}", utf8(((HttpContent) clientInbound.get(2)).content()));
            } finally {
                free(clientInbound);
            }
        });
    }

    @Test
    public void testClientRoleDuplexeDisableTransparentModeResumesRequestEncoding() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe clientPipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("client-http", new HttpClientDuplex());
            }, VrtSoConfig.asClient());

            clientPipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(true));
            clientPipe.channel().fireEvent(HttpThroughEvent.class, new HttpThroughEvent(false));
            HttpContextImpl clientContext = clientPipe.channel().findProtoContext(HttpContextImpl.class);
            assertNotNull(clientContext);
            assertFalse(clientContext.isTransparentMode());

            List<ByteBuf> clientOutbound = sendAndOutBound(clientPipe, new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/client-resume"), joinHeaders(DefaultLastHttpHeaders.class, Tuple.of(HttpHeaderNames.HOST, "example.com"), Tuple.of(HttpHeaderNames.CONTENT_TYPE, "application/json"), Tuple.of(HttpHeaderNames.CONTENT_LENGTH, "2")), new DefaultLastHttpContent(ascii("{}")));
            assertEquals(3, clientOutbound.size());
            assertEquals("POST /client-resume HTTP/1.1\r\nhost: example.com\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}", text(clientOutbound));
        });
    }
}
