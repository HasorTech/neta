/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "slots={0},fragmented={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2ClosedParentPushTest extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { 1, false }, new Object[] { 16, false }, new Object[] { 1, true }, new Object[] { 16, true });
    }

    private final int     slots;
    private final boolean fragmented;

    public Http2ClosedParentPushTest(int slots, boolean fragmented) {
        this.slots = slots;
        this.fragmented = fragmented;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void latePromisesCancelWithoutRetainingStreamsOrLosingTheDictionary() throws Throwable {
        autoCloseNeta(manager -> {
            ProtoConfig config = new ProtoConfig();
            config.setRcvSlotSize(slots);
            config.setSndSlotSize(slots);
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> ctx.addLast("h2", config, new Http2ObjectDuplex(false)), VrtSoConfig.asClient());
            Http2DecoderContent state = pipe.channel().findProtoContext(Http2DecoderContent.class);
            HpackEncoder encoder = new HpackEncoder(4096);

            try {
                free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
                prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                pipe.channel().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(1, Http2ErrorCode.CANCEL));
                pipe.channel().flush().get(5, TimeUnit.SECONDS);
                List<Http2Frame> initial = receiveAndOutBound(pipe);
                try {
                    assertEquals(1, initial.size());
                    assertEquals(Http2FrameType.RST_STREAM, initial.get(0).type());
                    assertEquals(1, initial.get(0).streamId());
                } finally {
                    free(initial);
                }
                assertRetired(pipe, state);

                for (int id = 2; id <= 200; id += 2) {
                    HttpHeaders fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/pushed", "x-late-history", "retained-dictionary-entry");
                    byte[] block;
                    try {
                        block = encoder.encode(fields);
                    } finally {
                        fields.release();
                    }
                    int firstLength = fragmented ? 1 : block.length;
                    byte[] payload = ByteBuffer.allocate(4 + firstLength).putInt(id).put(block, 0, firstLength).array();
                    assertNoMessages(receiveAndIntBound(pipe, Http2Frame.pushPromise(1, fragmented ? 0 : 4, payload)));
                    if (fragmented) {
                        assertNoMessages(receiveAndIntBound(pipe, Http2Frame.continuation(1, 4, Arrays.copyOfRange(block, 1, block.length))));
                    }
                    List<Http2Frame> frames = receiveAndOutBound(pipe);
                    try {
                        assertEquals(1, frames.size(), frames.toString());
                        assertEquals(Http2FrameType.RST_STREAM, frames.get(0).type());
                        assertEquals(id, frames.get(0).streamId());
                        assertEquals(Http2ErrorCode.CANCEL, readHttp2UnsignedInt(frames.get(0).payload(), frames.get(0).payloadOffset()));
                    } finally {
                        free(frames);
                    }

                    assertRetired(pipe, state);
                    assertFalse(state.isIdleOnWire(id), "retirement must preserve opened-ID history");
                }
                for (SoEvent event : pipe.channelEvents()) {
                    assertFalse(event.getData() instanceof Http2PushPromiseEvent, "late promise reached the application");
                }
                prepareHttp2ResponseDecoder(pipe, 3, HttpMethod.GET, "/next");
                HttpHeaders fields = headers(":status", "200", "x-late-history", "retained-dictionary-entry");
                byte[] block;
                try {
                    block = encoder.encode(fields);
                } finally {
                    fields.release();
                }
                assertEquals(2, block.length, "following response must reference the late-promise dictionary");
                List<HttpObject> received = receiveAndIntBound(pipe, Http2Frame.headers(3, 5, block));
                try {
                    assertTrue(received.stream().anyMatch(message -> message instanceof HttpHeaders && StringUtils.equals("retained-dictionary-entry", ((HttpHeaders) message).getString("x-late-history"))));
                } finally {
                    free(received);
                }

                assertRetired(pipe, state);
                assertFalse(pipe.channel().isClose());
                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
                SoEvent event;
                while ((event = pipe.channelEvents().poll()) != null) {
                    if (event.getData() instanceof AbstractHttp2Event) {
                        ((AbstractHttp2Event) event.getData()).release();
                    }
                }
            }
        });
    }

    @Test
    public void sentResetParentHistoryHasAnExactBoundWithoutEvictingRecentResets() throws Throwable {
        autoCloseNeta(manager -> {
            ProtoConfig config = new ProtoConfig();
            config.setSndSlotSize(slots);
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> ctx.addLast("h2", config, new Http2ObjectDuplex(false)), VrtSoConfig.asClient());
            Http2DecoderContent state = pipe.channel().findProtoContext(Http2DecoderContent.class);
            try {
                free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
                for (int id = 3; id <= 8191; id += 2) {
                    state.recordSentReset(id);
                }
                prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                pipe.channel().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(1, Http2ErrorCode.CANCEL));
                pipe.channel().flush().get(5, TimeUnit.SECONDS);
                List<Http2Frame> atLimit = receiveAndOutBound(pipe);
                try {
                    Http2Frame reset = findFrame(atLimit, Http2FrameType.RST_STREAM);
                    assertNotNull(reset);
                    assertEquals(1, reset.streamId());
                } finally {
                    free(atLimit);
                }
                assertTrue(state.hasSentResetForPushParent(1));
                assertTrue(state.hasSentResetForPushParent(3));
                assertTrue(state.hasSentResetForPushParent(8191));
                assertFalse(state.hasSentResetForPushParent(2));
                state.recordSentReset(1);
                HttpProtocolConnectionException overflow = assertThrows(HttpProtocolConnectionException.class, () -> state.recordSentReset(8193));
                assertEquals(Http2ErrorCode.ENHANCE_YOUR_CALM, overflow.errorCode());
                assertFalse(state.hasSentResetForPushParent(8193));

                prepareHttp2ResponseDecoder(pipe, 8193, HttpMethod.GET, "/overflow");
                pipe.channel().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(8193, Http2ErrorCode.CANCEL));
                assertTrue(waitUntil(() -> pipe.channelOutbound().stream().anyMatch(frame -> frame instanceof Http2Frame f && f.type() == Http2FrameType.GOAWAY), 5000));
                List<Http2Frame> rejected = receiveAndOutBound(pipe);
                try {
                    Http2Frame goaway = findFrame(rejected, Http2FrameType.GOAWAY);
                    assertNotNull(goaway);
                    assertEquals(Http2ErrorCode.ENHANCE_YOUR_CALM, readHttp2UnsignedInt(goaway.payload(), goaway.payloadOffset() + 4));
                    assertNull(findFrame(rejected, Http2FrameType.RST_STREAM));
                } finally {
                    free(rejected);
                }
                assertTrue(pipe.channel().isClose());
            } finally {
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }

    private void assertRetired(VirtualPipe pipe, Http2DecoderContent state) throws InterruptedException {
        assertTrue(waitUntil(() -> {
            synchronized (pipe.channel()) {
                return state.lastStreamId() == 0;
            }
        }, 5000), "closed stream retained");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectedParentRejectsPushWithoutRetainingReservationOrLosingDictionary() throws Throwable {
        verifyTunnelPush(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completedTunnelRejectsLatePushAsAConnectionError() throws Throwable {
        verifyTunnelPush(true);
    }

    private void verifyTunnelPush(boolean completed) throws Throwable {
        autoCloseNeta(manager -> {
            ProtoConfig config = new ProtoConfig();
            config.setRcvSlotSize(slots);
            config.setSndSlotSize(slots);
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> ctx.addLast("h2", config, new Http2ObjectDuplex(false)), VrtSoConfig.asClient());
            Http2DecoderContent state = pipe.channel().findProtoContext(Http2DecoderContent.class);
            HpackEncoder encoder = new HpackEncoder(4096);
            List<HttpObject> retained = null;

            try {
                free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
                free(sendAndOutBound(pipe, new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.CONNECT, "example.test:443", ByteBuf.EMPTY).streamId(1)));
                HttpHeaders fields = headers(":status", "200");
                try {
                    retained = receiveAndIntBound(pipe, Http2Frame.headers(1, 4, encoder.encode(fields)));
                } finally {
                    fields.release();
                }
                assertTrue(state.getStream(1).isTunnelEstablished());
                if (completed) {
                    free(receiveAndIntBound(pipe, Http2Frame.data(1, Http2Flags.END_STREAM, new byte[0])));
                    free(sendAndOutBound(pipe, new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1)));
                    assertEquals(Http2StreamState.CLOSED, state.getStream(1).state());
                } else {
                    free(retained);
                    retained = null;
                }
                free(receiveAndOutBound(pipe));
                fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/pushed", "x-tunnel-history", "retained-dictionary-entry");
                byte[] block;
                try {
                    block = encoder.encode(fields);
                } finally {
                    fields.release();
                }
                int first = fragmented ? 1 : block.length;
                byte[] payload = ByteBuffer.allocate(4 + first).putInt(2).put(block, 0, first).array();
                free(receiveAndIntBound(pipe, Http2Frame.pushPromise(1, fragmented ? 0 : 4, payload)));
                if (completed) {
                    assertTrue(waitUntil(() -> pipe.channelOutbound().stream().anyMatch(frame -> frame instanceof Http2Frame f && f.type() == Http2FrameType.GOAWAY), 1000));
                    List<Http2Frame> output = receiveAndOutBound(pipe);
                    try {
                        Http2Frame goaway = findFrame(output, Http2FrameType.GOAWAY);
                        assertNotNull(goaway);
                        assertEquals(Http2ErrorCode.PROTOCOL_ERROR, readHttp2UnsignedInt(goaway.payload(), goaway.payloadOffset() + 4));
                        assertNull(findFrame(output, Http2FrameType.RST_STREAM));
                    } finally {
                        free(output);
                    }
                    assertNull(findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class));
                    return;
                }
                if (fragmented) {
                    free(receiveAndIntBound(pipe, Http2Frame.continuation(1, 4, Arrays.copyOfRange(block, first, block.length))));
                }
                List<Http2Frame> output = receiveAndOutBound(pipe);
                try {
                    assertTrue(output.stream().anyMatch(frame -> frame.type() == Http2FrameType.RST_STREAM && frame.streamId() == 1 && readHttp2UnsignedInt(frame.payload(), frame.payloadOffset()) == Http2ErrorCode.PROTOCOL_ERROR), "connected parent was not reset: " + output);
                    assertTrue(output.stream().anyMatch(frame -> frame.type() == Http2FrameType.RST_STREAM && frame.streamId() == 2 && readHttp2UnsignedInt(frame.payload(), frame.payloadOffset()) == Http2ErrorCode.CANCEL), "promised stream was not cancelled: " + output);
                    assertFalse(output.stream().anyMatch(frame -> frame.type() == Http2FrameType.GOAWAY));
                } finally {
                    free(output);
                }

                assertNull(state.getStream(2), "refused promise retained");
                assertFalse(state.isIdleOnWire(2));
                for (SoEvent event : pipe.channelEvents())
                    assertFalse(event.getData() instanceof Http2PushPromiseEvent);
                prepareHttp2ResponseDecoder(pipe, 3, HttpMethod.GET, "/next");
                fields = headers(":status", "200", "x-tunnel-history", "retained-dictionary-entry");
                try {
                    block = encoder.encode(fields);
                } finally {
                    fields.release();
                }
                assertEquals(2, block.length, "must reference the rejected push dictionary");
                List<HttpObject> received = receiveAndIntBound(pipe, Http2Frame.headers(3, 5, block));
                try {
                    assertTrue(received.stream().anyMatch(message -> message instanceof HttpHeaders && StringUtils.equals("retained-dictionary-entry", ((HttpHeaders) message).getString("x-tunnel-history"))));
                    assertTrue(received.stream().noneMatch(HttpObject::isBad));
                } finally {
                    free(received);
                }

                assertFalse(pipe.channel().isClose());
                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
            } finally {
                if (retained != null) {
                    free(retained);
                }
                pipe.channel().closeNow();
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
                SoEvent event;
                while ((event = pipe.channelEvents().poll()) != null) {
                    if (event.getData() instanceof AbstractHttp2Event) {
                        ((AbstractHttp2Event) event.getData()).release();
                    }
                }
            }
        });
    }

    private void assertNoMessages(List<HttpObject> messages) throws Throwable {
        try {
            assertTrue(messages.isEmpty(), "late promise published objects");
        } finally {
            free(messages);
        }
    }
}
