/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.flow;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.codec.http.h2.Http2Context;
import org.eclipse.jetty.http2.HTTP2Session;
import org.eclipse.jetty.http2.frames.FrameType;
import org.eclipse.jetty.http2.frames.SettingsFrame;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "netaServer={0},transport={1},oneSlot={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2DuplexSettingsInteropTest extends Http2DuplexFlowTestSupport {
    public Http2DuplexSettingsInteropTest(boolean netaServer, String transport, boolean oneSlot) {
        super(netaServer, transport, oneSlot);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void repeatedPeerSettingsAcknowledgeEveryFrameAndResizeTheNextHeaderBlock() throws Exception {
        try (Exchange exchange = new Exchange(8192, 1)) {
            exchange.auditSettings = true;
            exchange.outboundField = "shared-dictionary-entry";
            exchange.smallExchange();
            for (int limit : new int[] { 32768, 16384, 32768 }) {
                exchange.sentFrames.clear();
                exchange.settings(List.of(Map.of(SettingsFrame.HEADER_TABLE_SIZE, 0), Map.of(SettingsFrame.HEADER_TABLE_SIZE, 128, SettingsFrame.MAX_FRAME_SIZE, limit), Map.of(0xeeee, -1), Map.of()));
                exchange.barriers();

                assertEquals(4, exchange.settingsAcks());
                assertEquals(limit, exchange.channel.findProtoContext(Http2Context.class).maxFrameSize());
                int stream = exchange.nextStream;
                exchange.smallExchange();
                WireFrame header = exchange.firstHeader(stream);
                assertArrayEquals(new byte[] { 0x20, 0x3f, 97 }, Arrays.copyOf(header.prefix, 3));
                assertEquals("shared-dictionary-entry", exchange.jettyFields.get(stream));
                exchange.sentFrames.forEach(frame -> assertTrue(frame.length <= limit, "oversized frame " + frame.length));
            }
            exchange.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fixedLocalTableLimitsConstrainTheIndependentPeerEncoder() throws Exception {
        // Jetty 9.4 omits the initial zero-capacity HPACK update; SettingsInteropTest covers its rejection.
        for (int limit : new int[] { 128, 8192 }) {
            try (Exchange exchange = new Exchange(8192, 1, limit)) {
                assertEquals(limit, ((HTTP2Session) exchange.session).getGenerator().getHpackEncoder().getTableCapacity());
                exchange.smallExchange();
                exchange.smallExchange();
                exchange.healthy();
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void settingsCannotInterleaveAnAlreadyStartedBlockedHeaderBlock() throws Exception {
        try (Exchange exchange = new Exchange(8192, 1)) {
            exchange.settings(List.of(Map.of(SettingsFrame.MAX_HEADER_LIST_SIZE, 65536)));
            exchange.barriers();
            exchange.auditSettings = true;
            exchange.outboundField = "x".repeat(50000);
            exchange.blockContinuations = true;
            int stream = exchange.begin(17);
            assertTrue(waitUntil(() -> exchange.blockedContinuations.get() > 0, 5000));
            WireFrame first = exchange.firstHeader(stream);
            assertEquals(0, first.flags & 4);
            int received = exchange.receivedSettings.get();
            exchange.settings(List.of(Map.of(SettingsFrame.HEADER_TABLE_SIZE, 0), Map.of(SettingsFrame.HEADER_TABLE_SIZE, 128)));

            assertTrue(waitUntil(() -> exchange.receivedSettings.get() == received + 2, 5000));
            assertEquals(0, exchange.settingsAcks(), "ACK must wait for END_HEADERS");
            exchange.blockContinuations = false;
            exchange.channel.flush().get(5, TimeUnit.SECONDS);
            exchange.finishOpen(stream, 17);
            assertEquals(exchange.outboundField, exchange.jettyFields.get(stream));
            exchange.barriers();
            assertEquals(2, exchange.settingsAcks());
            boolean endHeaders = false;
            for (WireFrame frame : exchange.sentFrames) {
                if (!endHeaders) {
                    assertTrue(frame.type == FrameType.HEADERS.getType() || frame.type == FrameType.CONTINUATION.getType(), "control frame interrupted a header block");
                    assertEquals(stream, frame.stream);
                    endHeaders = (frame.flags & 4) != 0;
                }
            }
            assertTrue(endHeaders);
            exchange.finishBody(stream, payload(17, stream));
            exchange.sentFrames.clear();
            exchange.outboundField = "after-settings";
            int next = exchange.nextStream;
            exchange.smallExchange();

            assertArrayEquals(new byte[] { 0x20, 0x3f, 97 }, Arrays.copyOf(exchange.firstHeader(next).prefix, 3));
            assertEquals("after-settings", exchange.jettyFields.get(next));

            exchange.healthy();
        }
    }
}
