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
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpObject;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Http2DecoderWindowUpdateTest extends Http2ObjectDecoderTestSupport {
    @Test
    public void testDecoderConsumesWindowUpdateInternally() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            HttpHeaders fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/");

            try {
                free(receiveAndIntBound(pipe, Http2Frame.headers(3, Http2Flags.END_HEADERS, encodeHeaders(fields))));
            } finally {
                fields.release();
            }
            Http2Frame frame = Http2Frame.windowUpdate(3, new byte[] { 0x00, 0x00, (byte) 0xFF, (byte) 0xFF });
            List<HttpObject> out = receiveAndIntBound(pipe, frame);
            assertTrue(out.isEmpty());

            assertTrue(pipe.channelEvents().isEmpty());
        });
    }

    @Test
    public void testDecoderRejectsWindowUpdateZeroIncrement() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            List<HttpObject> out = receiveAndIntBound(pipe, Http2Frame.windowUpdate(0, new byte[] { 0x00, 0x00, 0x00, 0x00 }));
            assertTrue(out.isEmpty());

            assertGoAway(pipe, 0, Http2ErrorCode.PROTOCOL_ERROR, "non-zero");
        });
    }

    @Test
    public void testDecoderRejectsWindowUpdateZeroIncrementOnStreamAsStreamError() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            HttpHeaders fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/");

            try {
                free(receiveAndIntBound(pipe, Http2Frame.headers(3, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, encodeHeaders(fields))));
            } finally {
                fields.release();
            }
            List<HttpObject> out = receiveAndIntBound(pipe, Http2Frame.windowUpdate(3, new byte[] { 0x00, 0x00, 0x00, 0x00 }));
            assertTrue(out.isEmpty());

            assertStreamReset(pipe, 3, Http2ErrorCode.PROTOCOL_ERROR);
        });
    }

    @Test
    public void testDecoderRejectsWindowUpdateOnIdleStream() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            List<HttpObject> out = receiveAndIntBound(pipe, Http2Frame.windowUpdate(3, new byte[] { 0x00, 0x00, 0x00, 0x01 }));
            assertTrue(out.isEmpty());

            assertGoAway(pipe, 0, Http2ErrorCode.PROTOCOL_ERROR, "idle");
        });
    }
}
