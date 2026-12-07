/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Http2DecoderHeaderSequenceTest extends Http2ObjectDecoderTestSupport {
    @Test
    public void testDecoderEmitsHttpObjectsAcrossContinuationFrames() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            byte[] headerBlock = encodeHeaders(headers(         //
                    HttpHeaderNames.PSEUDO_METHOD, "GET",//
                    HttpHeaderNames.PSEUDO_SCHEME, "http",//
                    HttpHeaderNames.PSEUDO_PATH, "/decode",     //
                    HttpHeaderNames.PSEUDO_AUTHORITY, "example.com"));
            int split = headerBlock.length / 2;

            List<HttpObject> out = receiveAndIntBound(pipe,//
                    Http2Frame.headers(3, Http2Flags.NONE, Arrays.copyOfRange(headerBlock, 0, split)),//
                    Http2Frame.continuation(3, Http2Flags.END_HEADERS, Arrays.copyOfRange(headerBlock, split, headerBlock.length)),//
                    Http2Frame.data(3, Http2Flags.END_STREAM, "done".getBytes(StandardCharsets.US_ASCII)));

            try {
                assertEquals(3, out.size());
                HttpRequest request = (HttpRequest) out.get(0);
                LastHttpHeaders headersMessage = (LastHttpHeaders) out.get(1);
                LastHttpContent dataMessage = (LastHttpContent) out.get(2);

                assertEquals(3, request.streamId());
                assertEquals(HttpMethod.GET, request.method());
                assertEquals("/decode", request.uri());
                assertEquals("example.com", headersMessage.getString(HttpHeaderNames.HOST));
                assertEquals("done", dataMessage.content().readString(dataMessage.content().readableBytes(), StandardCharsets.US_ASCII));
                assertEquals(HttpVersion.HTTP_2_0, pipe.channel().findProtoContext(HttpVersion.class));
                assertEquals(HttpScope.STREAM, pipe.channel().findProtoContext(HttpScope.class));
            } finally {
                free(out);
            }
        });
    }

    @Test
    public void testDecoderRejectsHeadersOnConnectionStream() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            HttpHeaders header1 = headers(                      //
                    HttpHeaderNames.PSEUDO_METHOD, "GET",//
                    HttpHeaderNames.PSEUDO_SCHEME, "http",//
                    HttpHeaderNames.PSEUDO_PATH, "/invalid");
            List<HttpObject> out = receiveAndIntBound(pipe, Http2Frame.headers(0, Http2Flags.END_HEADERS, encodeHeaders(header1)));
            assertTrue(out.isEmpty());
            assertGoAway(pipe, 0, Http2ErrorCode.PROTOCOL_ERROR, "nonzero");
        });
    }

    @Test
    public void testDecoderRejectsInterleavedContinuationEnvelope() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            byte[] headerBlock = encodeHeaders(headers(         //
                    HttpHeaderNames.PSEUDO_METHOD, "GET",//
                    HttpHeaderNames.PSEUDO_PATH, "/fragmented", //
                    HttpHeaderNames.PSEUDO_AUTHORITY, "example.com"));

            int split = headerBlock.length / 2;
            List<HttpObject> out = receiveAndIntBound(pipe,//
                    Http2Frame.headers(3, Http2Flags.NONE, Arrays.copyOfRange(headerBlock, 0, split)),//
                    Http2Frame.data(3, Http2Flags.NONE, "bad".getBytes(StandardCharsets.US_ASCII)));

            assertTrue(out.isEmpty());
            assertGoAway(pipe, 0, Http2ErrorCode.PROTOCOL_ERROR, "CONTINUATION");
        });
    }
}
