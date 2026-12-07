/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.List;
import net.hasor.neta.channel.ProtoExceptionHolder;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpProtocolStateException;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2DecoderExceptionTest extends Http2ObjectDecoderTestSupport {
    private static class ClearFlagExceptionHolder implements ProtoExceptionHolder {
        private boolean cleared;

        @Override
        public void clear() {
            this.cleared = true;
        }
    }

    @Test
    public void testDecoderDoesNotHandleGenericHttpProtocolException() {
        Http2ObjectDecoder decoder = new Http2ObjectDecoder(true);
        ClearFlagExceptionHolder holder = new ClearFlagExceptionHolder();

        ProtoStatus status = decoder.onError(null, new HttpProtocolStateException("generic-http-error"), holder);

        assertEquals(ProtoStatus.Next, status);
        assertFalse(holder.cleared);
    }

    @Test
    public void testDecoderTurnsConnectionErrorIntoGoawayAndClosesChannel() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            HttpHeaders header1 = headers(                      //
                    HttpHeaderNames.PSEUDO_METHOD, "GET",//
                    HttpHeaderNames.PSEUDO_SCHEME, "http",//
                    HttpHeaderNames.PSEUDO_PATH, "/ok",         //
                    HttpHeaderNames.PSEUDO_AUTHORITY, "example.com");
            List<HttpObject> accepted = receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_HEADERS, encodeHeaders(header1)));

            try {
                assertEquals(2, accepted.size());
            } finally {
                free(accepted);
            }

            List<HttpObject> out = receiveAndIntBound(pipe, Http2Frame.settings(Http2Flags.NONE, new byte[] { 0x01, 0x02, 0x03, 0x04, 0x05 }));
            assertTrue(out.isEmpty());

            assertGoAway(pipe, 1, Http2ErrorCode.FRAME_SIZE_ERROR, "multiple of 6");
        });
    }
}
