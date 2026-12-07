/*
 * Copyright 2008-2009 the original author or authors.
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
import static org.junit.jupiter.api.Assertions.*;

public class Http2DecoderPushPromiseTest extends Http2ObjectDecoderTestSupport {
    @Test
    public void testDecoderTurnsPushPromiseIntoEventAcrossContinuationFrames() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2-message", new Http2ObjectDuplex(false));
            }, VrtSoConfig.asClient());
            prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");

            HttpHeaders header1 = headers(HttpHeaderNames.PSEUDO_STATUS, "200");
            free(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_HEADERS, encodeHeaders(header1))));

            HttpHeaders header2 = headers(                      //
                    HttpHeaderNames.PSEUDO_METHOD, "GET",//
                    HttpHeaderNames.PSEUDO_SCHEME, "https",//
                    HttpHeaderNames.PSEUDO_PATH, "/asset.js",   //
                    HttpHeaderNames.PSEUDO_AUTHORITY, "example.com");
            List<Http2Frame> pushFrames = pushPromiseFrames(1, 2, header2, 4096, 16);
            List<HttpObject> out = receiveAndIntBound(pipe, pushFrames.toArray());
            assertTrue(out.isEmpty());

            Http2PushPromiseEvent event = findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class);
            assertNotNull(event);
            assertEquals(1L, event.streamId());
            assertEquals(2, event.promisedStreamId());
            assertEquals("GET", event.headers().getString(HttpHeaderNames.PSEUDO_METHOD));
            assertEquals("/asset.js", event.headers().getString(HttpHeaderNames.PSEUDO_PATH));
        });
    }

    @Test
    public void testDecoderRejectsPushPromiseWithOddPromisedStreamId() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2-message", new Http2ObjectDuplex(false));
            }, VrtSoConfig.asClient());
            prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");

            HttpHeaders header1 = headers(HttpHeaderNames.PSEUDO_STATUS, "200");
            free(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_HEADERS, encodeHeaders(header1))));

            HttpHeaders header2 = headers(                      //
                    HttpHeaderNames.PSEUDO_METHOD, "GET",//
                    HttpHeaderNames.PSEUDO_PATH, "/asset.js",   //
                    HttpHeaderNames.PSEUDO_AUTHORITY, "example.com");
            List<Http2Frame> pushFrames = pushPromiseFrames(1, 3, header2, 4096, 16384);
            List<HttpObject> out = receiveAndIntBound(pipe, pushFrames.toArray());
            assertTrue(out.isEmpty());

            assertGoAway(pipe, 0, Http2ErrorCode.PROTOCOL_ERROR, "server-initiated");
        });
    }

    @Test
    public void testDecoderRejectsPushPromiseWithNonIncreasingPromisedStreamId() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2-message", new Http2ObjectDuplex(false));
            }, VrtSoConfig.asClient());
            prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");

            HttpHeaders header1 = headers(HttpHeaderNames.PSEUDO_STATUS, "200");
            free(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_HEADERS, encodeHeaders(header1))));

            HttpHeaders header2 = headers(                      //
                    HttpHeaderNames.PSEUDO_METHOD, "GET",//
                    HttpHeaderNames.PSEUDO_SCHEME, "https",//
                    HttpHeaderNames.PSEUDO_PATH, "/asset.js",   //
                    HttpHeaderNames.PSEUDO_AUTHORITY, "example.com");
            free(receiveAndIntBound(pipe, pushPromiseFrames(1, 4, header2, 4096, 16384).toArray()));

            List<HttpObject> out = receiveAndIntBound(pipe, pushPromiseFrames(1, 2, header2, 4096, 16384).toArray());
            assertTrue(out.isEmpty());

            assertGoAway(pipe, 4, Http2ErrorCode.PROTOCOL_ERROR, "greater than prior remote stream ids");
        });
    }

    @Test
    public void testDecoderRejectsPushPromiseOnHalfClosedRemoteParent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLast("h2-message", new Http2ObjectDuplex(false));
            }, VrtSoConfig.asClient());
            DefaultHttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/");
            request.scheme("https");
            request.streamId(1);
            DefaultLastHttpHeaders requestHeaders = new DefaultLastHttpHeaders();
            requestHeaders.streamId(1);
            requestHeaders.addHeader("host", "example.com");
            free(sendAndOutBound(pipe, request, requestHeaders));

            HttpHeaders header1 = headers(HttpHeaderNames.PSEUDO_STATUS, "200");
            free(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, encodeHeaders(header1))));

            HttpHeaders header2 = headers(                      //
                    HttpHeaderNames.PSEUDO_METHOD, "GET",//
                    HttpHeaderNames.PSEUDO_PATH, "/asset.js",   //
                    HttpHeaderNames.PSEUDO_AUTHORITY, "example.com");
            List<HttpObject> out = receiveAndIntBound(pipe, pushPromiseFrames(1, 2, header2, 4096, 16384).toArray());
            assertTrue(out.isEmpty());

            assertGoAway(pipe, 0, Http2ErrorCode.PROTOCOL_ERROR, "half-closed(local)");
        });
    }

    @Test
    public void testDecoderRejectsPushPromiseReceivedByServerEndpoint() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            Http2Frame frame = Http2Frame.pushPromise(1, Http2Flags.END_HEADERS, new byte[] { 0x00, 0x00, 0x00, 0x02 });
            List<HttpObject> out = receiveAndIntBound(pipe, frame);
            assertTrue(out.isEmpty());

            assertGoAway(pipe, 0, Http2ErrorCode.PROTOCOL_ERROR, "must not receive PUSH_PROMISE");
        });
    }
}
