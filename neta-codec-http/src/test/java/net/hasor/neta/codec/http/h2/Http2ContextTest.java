/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpProtocolStateException;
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
    public void onlyPeerSettingsFrameCompletesIndependentWaiters() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, context -> context.addLast("h2", new Http2ObjectDuplex(true)), VrtSoConfig.asServer());
            Http2ContextImpl context = (Http2ContextImpl) pipe.channel().findProtoContext(Http2Context.class);
            var cancelled = context.whenPeerSettingsReceived();
            var waiting = context.whenPeerSettingsReceived();
            assertTrue(cancelled.cancel());

            // HTTP2-Settings supplies a limit before the peer sends its connection preface.
            context.applyH2cUpgradeSettings(new byte[] { 0, 3, 0, 0, 0, 5 });
            assertEquals(5, context.maxConcurrentStreams());
            assertFalse(waiting.isDone());
            assertEquals(0, context.frameStatus().getPendingControls());

            free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[] { 0, 3, 0, 0, 0, 7 })));
            waiting.get(5, TimeUnit.SECONDS);
            assertTrue(cancelled.isCancelled());
            assertEquals(7, context.maxConcurrentStreams());
            assertTrue(context.whenPeerSettingsReceived().isDone());
        });
    }

    @Test
    public void closeBeforePeerSettingsFailsWaiters() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, context -> context.addLast("h2", new Http2ObjectDuplex(true)), VrtSoConfig.asServer());
            Http2Context context = pipe.channel().findProtoContext(Http2Context.class);
            var waiting = context.whenPeerSettingsReceived();
            pipe.channel().close().get(5, TimeUnit.SECONDS);

            ExecutionException error = assertThrows(ExecutionException.class, () -> waiting.get(5, TimeUnit.SECONDS));
            assertInstanceOf(HttpProtocolStateException.class, error.getCause());
            assertSame(error.getCause(), context.whenPeerSettingsReceived().getCause());
        });
    }
}
