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
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "slots={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2PushResetObservationTest extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { 1 }, new Object[] { 16 });
    }

    private final int slots;

    public Http2PushResetObservationTest(int slots) {
        this.slots = slots;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void zeroWindowResetEventCanPrecedeItsOutputFrame() throws Throwable {
        verifyDeferredReset(0, Http2ErrorCode.PROTOCOL_ERROR);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void overflowWindowResetEventCanPrecedeItsOutputFrame() throws Throwable {
        verifyDeferredReset(Integer.MAX_VALUE, Http2ErrorCode.FLOW_CONTROL_ERROR);
    }

    private void verifyDeferredReset(int increment, long errorCode) throws Throwable {
        autoCloseNeta(manager -> {
            AtomicBoolean paused = new AtomicBoolean();
            VirtualPipe pipe = openVirtualPipe(manager, ctx -> {
                ProtoConfig config = new ProtoConfig();
                config.setSndSlotSize(slots);
                config.setRcvSlotSize(slots);
                ctx.addLastEncoder("gate", config, (context, src, dst) -> {
                    while (!paused.get() && src.hasMore() && dst.hasSlot())
                        dst.offerMessage(src.takeMessage());
                    return ProtoStatus.Next;
                });
                ctx.addLast("h2", config, new Http2ObjectDuplex(true, Http2Settings.defaultLocalSettings(true).enablePush(true).maxConcurrentStreams(1)));
            }, VrtSoConfig.asServer());

            try {
                pipe.channel().receiveData(Http2Frame.settings(0, ByteBuffer.allocate(6).putShort((short) 3).putInt(1).array()));
                prepareHttp2ResponseEncoder(pipe, 1);
                pipe.channel().flush().get(5, TimeUnit.SECONDS);
                free(receiveAndOutBound(pipe));
                promise(pipe, 2);
                pipe.channel().flush().get(5, TimeUnit.SECONDS);
                List<Http2Frame> initial = receiveAndOutBound(pipe);
                try {
                    assertEquals(1, initial.size());
                    assertPromise(initial.get(0), 2);
                } finally {
                    free(initial);
                }
                Http2DecoderContent state = pipe.channel().findProtoContext(Http2DecoderContent.class);
                assertEquals(Http2StreamState.RESERVED_LOCAL, state.getStream(2).state());
                clearEvents(pipe);
                paused.set(true);
                pipe.channel().receiveData(Http2Frame.windowUpdate(2, ByteBuffer.allocate(4).putInt(increment).array()));
                assertTrue(waitUntil(() -> findEvent(pipe.channelEvents(), Http2ResetEvent.class) != null, 5000));
                Http2ResetEvent reset = findEvent(pipe.channelEvents(), Http2ResetEvent.class);
                assertEquals(2, reset.streamId());
                assertEquals(errorCode, reset.errorCode());
                assertFalse(reset.isRemote());
                assertNull(state.getStream(2));
                assertTrue(pipe.channelOutbound().isEmpty(), "event delivery does not imply frame delivery");

                // Drain neither operation until both have traversed the real encoder.
                paused.set(false);
                promise(pipe, 4);
                pipe.channel().flush().get(5, TimeUnit.SECONDS);
                List<Http2Frame> output = receiveAndOutBound(pipe);
                try {
                    assertEquals(2, output.size());
                    Http2Frame frame = output.get(0);
                    assertEquals(Http2FrameType.RST_STREAM, frame.type());
                    assertEquals(2, frame.streamId());
                    assertEquals(4, frame.payloadLength());
                    assertEquals(errorCode, ByteBuffer.wrap(frame.payload(), frame.payloadOffset(), 4).getInt());
                    assertPromise(output.get(1), 4);
                } finally {
                    free(output);
                }

                assertEquals(Http2StreamState.RESERVED_LOCAL, state.getStream(4).state());
                assertFalse(pipe.channel().isClose());
                assertNull(findEvent(pipe.channelEvents(), Http2GoawayEvent.class));
                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            } finally {
                pipe.channel().closeNow();
                clearEvents(pipe);
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            }
        });
    }

    private void promise(VirtualPipe pipe, int id) {
        HttpHeaders fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.com", ":path", "/pushed");
        try {
            pipe.channel().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, id, fields));
        } finally {
            fields.release();
        }
    }

    private static void assertPromise(Http2Frame frame, int id) {
        assertEquals(Http2FrameType.PUSH_PROMISE, frame.type());
        assertEquals(1, frame.streamId());
        assertTrue(Http2Flags.endHeaders(frame.flags()));
        assertEquals(id, readHttp2Int31(frame.payload(), frame.payloadOffset()));
    }

    private static void clearEvents(VirtualPipe pipe) {
        SoEvent event;
        while ((event = pipe.channelEvents().poll()) != null) {
            if (event.getData() instanceof AbstractHttp2Event) {
                ((AbstractHttp2Event) event.getData()).release();
            }
        }
    }
}
