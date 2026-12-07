/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http;
import java.util.List;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpContextPublicationTest extends AbstractHttpTest {
    @Test
    public void serverActivityIncludesPartialInputAndEveryPipelinedResponse() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, context -> context.addLast("http", new HttpServerDuplex()), VrtSoConfig.asServer());
            HttpContext state = pipe.channel().findProtoContext(HttpContext.class);
            assertNotNull(state);
            assertFalse(hasMessageProgress(state));

            free(receiveAndIntBound(pipe, ascii("PO")));
            assertTrue(hasMessageProgress(state));

            free(receiveAndIntBound(pipe, ascii("ST / HTTP/1.1\r\nHost: example.com\r\nContent-Length: 3\r\n\r\na")));
            assertTrue(hasMessageProgress(state));

            free(receiveAndIntBound(pipe, ascii("bc")));
            assertTrue(hasMessageProgress(state));

            free(sendAndOutBound(pipe, emptyResponse()));
            assertFalse(hasMessageProgress(state));
            String request = "GET / HTTP/1.1\r\nHost: example.com\r\n\r\n";
            free(receiveAndIntBound(pipe, ascii(request + request)));
            free(sendAndOutBound(pipe, emptyResponse()));
            assertTrue(hasMessageProgress(state));

            free(sendAndOutBound(pipe, emptyResponse()));

            assertFalse(hasMessageProgress(state));
            assertFalse(state.isTransparentMode());
        });
    }

    private static boolean hasMessageProgress(HttpContext state) {
        return state.sentRequests() != state.receivedResponses() || state.receivedRequests() != state.publishedResponses()
                || state.decodingRequest() || state.decodingResponse() || state.encodingRequest() || state.encodingResponse();
    }

    private static DefaultFullHttpResponse emptyResponse() {
        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK);
        response.setHeader("content-length", "0");
        return response;
    }

    @Test
    public void clientActivityIncludesFinalResponseBodyAfterInformationalResponse() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, context -> context.addLast("http", new HttpClientDuplex()), VrtSoConfig.asClient());
            HttpContext state = pipe.channel().findProtoContext(HttpContext.class);
            assertNotNull(state);

            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/");
            request.setHeader("host", "example.com");
            free(sendAndOutBound(pipe, request));
            assertTrue(hasMessageProgress(state));

            free(receiveAndIntBound(pipe, ascii("HTTP/1.1 100 Continue\r\n\r\n")));
            assertTrue(hasMessageProgress(state));

            free(receiveAndIntBound(pipe, ascii("HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\na")));
            assertTrue(hasMessageProgress(state));

            free(receiveAndIntBound(pipe, ascii("bc")));
            assertFalse(hasMessageProgress(state));
        });
    }

    @Test
    public void acceptedConnectChangesTheReadOnlyViewToTunnelMode() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, context -> context.addLast("http", new HttpServerDuplex()), VrtSoConfig.asServer());
            HttpContext state = pipe.channel().findProtoContext(HttpContext.class);
            assertNotNull(state);
            free(receiveAndIntBound(pipe, ascii("CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")));

            assertTrue(hasMessageProgress(state));
            assertFalse(state.isTransparentMode());

            free(sendAndOutBound(pipe, new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK)));
            assertTrue(state.isTransparentMode());
        });
    }

    @Test
    public void requestsReplaceExternalBindingsAndTrackProtocolChanges() throws Throwable {
        autoCloseNeta(neta -> {
            ProtoContext[] captured = new ProtoContext[1];
            VirtualPipe pipe = openVirtualPipe(neta, context -> {
                captured[0] = context;
                context.addLastDecoder("request", new HttpRequestDecoder());
            }, VrtSoConfig.asServer());

            HttpContext published = captured[0].context(HttpContext.class);
            assertNotNull(published);
            assertSame(published, captured[0].context(HttpContextImpl.class));
            assertSame(published, pipe.channel().findProtoContext(HttpContext.class));

            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_1, HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                String wire = "GET / " + version.text() + "\r\nHost: example.com\r\nConnection: keep-alive\r\n\r\n";
                captured[0].context(HttpVersion.class, HttpVersion.HTTP_3_0);
                captured[0].context(HttpScope.class, HttpScope.STREAM);
                List<HttpObject> messages = receiveAndIntBound(pipe, ascii(wire));
                try {
                    assertEquals(version, captured[0].context(HttpVersion.class));
                    assertEquals(HttpScope.CONNECTION, captured[0].context(HttpScope.class));
                } finally {
                    free(messages);
                }

                captured[0].context(HttpVersion.class, null);
                captured[0].context(HttpScope.class, null);
                messages = receiveAndIntBound(pipe, ascii(wire));
                try {
                    assertEquals(version, captured[0].context(HttpVersion.class));
                    assertEquals(HttpScope.CONNECTION, captured[0].context(HttpScope.class));
                } finally {
                    free(messages);
                }
            }
        });
    }

    @Test
    public void responsesReplaceExternalBindingsAndTrackProtocolChanges() throws Throwable {
        autoCloseNeta(neta -> {
            ProtoContext[] captured = new ProtoContext[1];
            VirtualPipe pipe = openVirtualPipe(neta, context -> {
                captured[0] = context;
                context.addLastDecoder("response", new HttpResponseDecoder());
            }, VrtSoConfig.asClient());

            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_1, HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                String wire = version.text() + " 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n";
                captured[0].context(HttpVersion.class, HttpVersion.HTTP_3_0);
                captured[0].context(HttpScope.class, HttpScope.STREAM);
                List<HttpObject> messages = receiveAndIntBound(pipe, ascii(wire));
                try {
                    assertEquals(version, captured[0].context(HttpVersion.class));
                    assertEquals(HttpScope.CONNECTION, captured[0].context(HttpScope.class));
                } finally {
                    free(messages);
                }

                captured[0].context(HttpVersion.class, null);
                captured[0].context(HttpScope.class, null);
                messages = receiveAndIntBound(pipe, ascii(wire));
                try {
                    assertEquals(version, captured[0].context(HttpVersion.class));
                    assertEquals(HttpScope.CONNECTION, captured[0].context(HttpScope.class));
                } finally {
                    free(messages);
                }
            }
        });
    }
}
