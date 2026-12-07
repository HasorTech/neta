/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class Http2ContextTest extends AbstractHttp2Test {
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void duplexRegistersTheConnectionContextWithInitialSettings(boolean server) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, context -> context.addLast("h2", new Http2ObjectDuplex(server)), VrtSoConfig.asServer());
            Http2Context context = pipe.channel().findProtoContext(Http2Context.class);
            assertNotNull(context);
            assertEquals(server, context.isServer());
            assertEquals(!server, context.isClient());
            assertEquals(!server, context.isReady());
            assertTrue(context.maxConcurrentStreams() > 0);
            assertTrue(context.initialWindowSize() > 0);
            assertTrue(context.maxFrameSize() >= 16384);
            assertEquals(0, context.lastStreamId());

            free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
            assertTrue(context.isReady());
        });
    }

    @Test
    public void frameSnapshotReportsTheStreamOwningAnIncompleteHeaderBlock() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, context -> context.addLast("h2", new Http2ObjectDuplex(true)), VrtSoConfig.asServer());
            Http2Context context = pipe.channel().findProtoContext(Http2Context.class);
            free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));

            HttpHeaders headers = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/");
            byte[] block;
            try {
                block = encodeHeaders(headers);
            } finally {
                headers.release();
            }

            free(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_STREAM, block)));
            Http2FrameStatus incomplete = context.frameStatus();
            assertEquals(1, incomplete.getInboundHeaderBlockStreamId());
            assertEquals(-1, incomplete.getOutboundHeaderBlockStreamId());

            free(receiveAndIntBound(pipe, Http2Frame.continuation(1, Http2Flags.END_HEADERS, new byte[0])));
            assertEquals(-1, context.frameStatus().getInboundHeaderBlockStreamId());
            assertEquals(1, incomplete.getInboundHeaderBlockStreamId());
            assertTrue(context.hasTrackedStreams());
        });
    }

    @Test
    public void contextReflectsTheDecoderRole() {
        for (boolean server : new boolean[] { true, false }) {
            Http2DecoderContent state = new Http2DecoderContent(server, new Http2Settings().headerTableSize(4096).maxHeaderListSize(8192));
            try {
                Http2Context context = new Http2ContextImpl(server, state);
                assertEquals(server, context.isServer());
                assertEquals(!server, context.isClient());
            } finally {
                state.releaseAll();
            }
        }
    }
}
