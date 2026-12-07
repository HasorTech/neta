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
import net.hasor.neta.codec.http.HttpObject;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2DecoderConnectionFramesTest extends Http2ObjectDecoderTestSupport {
    @Test
    public void testDecoderConsumesSettingsInternally() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            Http2Frame settings = Http2Frame.settings(Http2Flags.NONE, new byte[] { 0x00, 0x01, 0x00, 0x00, 0x10, 0x00 });
            List<HttpObject> out = receiveAndIntBound(pipe, settings);
            assertTrue(out.isEmpty());
            assertTrue(pipe.channelEvents().isEmpty());
        });
    }

    @Test
    public void testDecoderTurnsPriorityIntoEvent() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            List<HttpObject> out = receiveAndIntBound(pipe, priorityFrame(3, 1, 16, true));
            assertTrue(out.isEmpty());

            Http2PriorityEvent event = findEvent(pipe.channelEvents(), Http2PriorityEvent.class);
            assertNotNull(event);
            assertEquals(3L, event.streamId());
            assertEquals(1, event.streamDependency());
            assertEquals(16, event.weight());
            assertTrue(event.exclusive());
        });
    }

    @Test
    public void testDecoderRejectsSettingsNotMultipleOf6() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            Http2Frame frame = Http2Frame.settings(Http2Flags.NONE, new byte[] { 0x01, 0x02, 0x03, 0x04, 0x05 });
            List<HttpObject> out = receiveAndIntBound(pipe, frame);
            assertTrue(out.isEmpty());

            assertGoAway(pipe, 0, Http2ErrorCode.FRAME_SIZE_ERROR, "multiple of 6");
        });
    }

    @Test
    public void testDecoderRejectsGoawayTooShort() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            List<HttpObject> out = receiveAndIntBound(pipe, Http2Frame.goaway(new byte[] { 0x00, 0x00, 0x00, 0x01 }));
            assertTrue(out.isEmpty());

            assertGoAway(pipe, 0, Http2ErrorCode.FRAME_SIZE_ERROR, "GOAWAY");
        });
    }

    @Test
    public void testDecoderRejectsSettingsAckWithPayload() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            List<HttpObject> out = receiveAndIntBound(pipe, Http2Frame.settings(Http2Flags.ACK, new byte[] { 0x00 }));
            assertTrue(out.isEmpty());
            assertGoAway(pipe, 0, Http2ErrorCode.FRAME_SIZE_ERROR, "empty payload");
        });
    }

    @Test
    public void testDecoderRejectsPingOnANonzeroStream() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ctx.addLastDecoder("h2-message-decoder", new Http2ObjectDecoder(true));
            }, VrtSoConfig.asServer());

            Http2Frame frame = new Http2Frame(Http2FrameType.PING, Http2Flags.NONE, 1, new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 });
            List<HttpObject> out = receiveAndIntBound(pipe, frame);
            assertTrue(out.isEmpty());
            assertGoAway(pipe, 0, Http2ErrorCode.PROTOCOL_ERROR, "PING");
            assertTrue(pipe.channelInboundErrors().isEmpty());
        });
    }
}
