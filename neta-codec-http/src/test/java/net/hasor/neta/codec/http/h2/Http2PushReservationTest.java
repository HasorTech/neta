/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0},slots={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2PushReservationTest extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false, 1 }, new Object[] { false, 16 }, new Object[] { true, 1 }, new Object[] { true, 16 });
    }

    private final boolean server;
    private final int     slots;

    public Http2PushReservationTest(boolean server, int slots) {
        this.server = server;
        this.slots = slots;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void reservationLimitRejectsOnlyTheNewPromiseAndResetReturnsCapacity() throws Throwable {
        verifyReservationLimit(true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unfragmentedRefusalPreservesTheFollowingDictionary() throws Throwable {
        verifyReservationLimit(false);
    }

    private void verifyReservationLimit(boolean split) throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.fill();
                h.promise(2050, split, "new-dictionary-entry");
                assertNull(h.state.getStream(2050), "overflow promise retained a stream");
                Http2ResetEvent refused = findEvent(h.pipe.channelEvents(), Http2ResetEvent.class);
                assertNotNull(refused);
                assertEquals(2050, refused.streamId());
                assertEquals(Http2ErrorCode.ENHANCE_YOUR_CALM, refused.errorCode());
                assertFalse(refused.isRemote());
                if (!server) {
                    List<Http2Frame> output = receiveAndOutBound(h.pipe);
                    try {
                        assertTrue(output.stream().anyMatch(f -> f.type() == Http2FrameType.RST_STREAM && f.streamId() == 2050 && ByteBuffer.wrap(f.payload(), f.payloadOffset(), 4).getInt() == Http2ErrorCode.ENHANCE_YOUR_CALM));
                    } finally {
                        free(output);
                    }
                } else {
                    assertTrue(h.pipe.channelOutbound().isEmpty(), "unsent promise must not emit a reset");
                }
                h.clearEvents();
                h.reset(2);
                h.promise(2052, split, "new-dictionary-entry");
                if (!server) {
                    Http2PushPromiseEvent accepted = findEvent(h.pipe.channelEvents(), Http2PushPromiseEvent.class);
                    assertNotNull(accepted);
                    assertEquals("new-dictionary-entry", accepted.headers().getString("x-dictionary"));
                }
                h.assertReserved(2052);
                h.healthy();
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void queuedAndAlreadyReservedPromisesShareTheSameCapacity() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                for (int id = 2; id <= 1920; id += 2) {
                    h.promise(id, false, "sent");
                    h.assertReserved(id);
                }
                h.paused.set(true);
                for (int id = 1922; id <= 2048; id += 2)
                    h.promise(id, false, "queued");
                if (server) {
                    assertEquals(Http2StreamState.IDLE, h.state.getStream(2048).state());
                }
                h.promise(2050, false, "overflow");
                assertNull(h.state.getStream(2050));
                Http2ResetEvent refused = findEvent(h.pipe.channelEvents(), Http2ResetEvent.class);
                assertNotNull(refused);
                assertEquals(2050, refused.streamId());
                assertEquals(Http2ErrorCode.ENHANCE_YOUR_CALM, refused.errorCode());
                h.paused.set(false);
                h.pipe.channel().flush().get(5, TimeUnit.SECONDS);
                free(receiveAndOutBound(h.pipe));
                h.assertReserved(2048);
                h.reset(2);
                h.promise(2052, false, "recovered");
                h.assertReserved(2052);
                h.healthy();
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void openingResponseReturnsReservationCapacityWithoutCompletingTheResponse() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.fill();
                h.openResponse(2);
                h.promise(2050, false, "following");

                h.assertReserved(2050);
                assertNotNull(h.state.getStream(2));
                assertEquals(server ? Http2StreamState.HALF_CLOSED_REMOTE : Http2StreamState.HALF_CLOSED_LOCAL, h.state.getStream(2).state());
                h.healthy();
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void repeatedCancellationDoesNotSpendLifetimeReservationCapacity() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                for (int id = 2; id <= 4096; id += 2) {
                    h.promise(id, false, "repeat");
                    h.assertReserved(id);
                    h.reset(id);
                    assertNull(h.state.getStream(id));
                }
                h.healthy();
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void windowUpdatesRespectTheReservedStreamDirection() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.promise(2, false, "reserved");
                h.assertReserved(2);
                free(receiveAndOutBound(h.pipe, Http2Frame.windowUpdate(2, ByteBuffer.allocate(4).putInt(5).array())));
                if (!server) {
                    Http2GoawayEvent error = findEvent(h.pipe.channelEvents(), Http2GoawayEvent.class);
                    assertNotNull(error);
                    assertEquals(Http2ErrorCode.PROTOCOL_ERROR, error.errorCode());
                    return;
                }

                assertEquals(65540, h.state.getStream(2).sendWindow());
                free(receiveAndOutBound(h.pipe, Http2Frame.settings(0, ByteBuffer.allocate(6).putShort((short) 4).putInt(0).array())));

                assertEquals(5, h.state.getStream(2).sendWindow());
                h.assertReserved(2);
                h.openResponse(2);
                ByteBuf body = ByteBuf.wrap(new byte[6]);
                List<Http2Frame> first = sendAndOutBound(h.pipe, new DefaultLastHttpContent(body).streamId(2));

                try {
                    Http2Frame data = findFrame(first, Http2FrameType.DATA);
                    assertNotNull(data);
                    assertEquals(5, data.payloadLength());
                    assertFalse(Http2Flags.endStream(data.flags()));
                } finally {
                    free(first);
                }
                List<Http2Frame> last = receiveAndOutBound(h.pipe, Http2Frame.windowUpdate(2, ByteBuffer.allocate(4).putInt(1).array()));
                try {
                    Http2Frame data = findFrame(last, Http2FrameType.DATA);
                    assertNotNull(data);
                    assertEquals(1, data.payloadLength());
                    assertTrue(Http2Flags.endStream(data.flags()));
                } finally {
                    free(last);
                }
                assertEquals(0, body.refCnt());
                h.healthy();
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidReservedWindowUpdatesHaveDirectionSpecificErrorScope() throws Throwable {
        autoCloseNeta(manager -> {
            for (int increment : new int[] { 0, Integer.MAX_VALUE }) {
                try (Harness h = new Harness(manager)) {
                    h.promise(2, false, "reserved");
                    h.assertReserved(2);
                    h.pipe.channel().receiveData(Http2Frame.windowUpdate(2, ByteBuffer.allocate(4).putInt(increment).array()));
                    if (server) {
                        assertTrue(waitUntil(() -> !h.pipe.channelOutbound().isEmpty(), 5000), "missing reset output");
                        h.pipe.channel().flush().get(5, TimeUnit.SECONDS);
                        List<Http2Frame> output = receiveAndOutBound(h.pipe);
                        try {
                            assertEquals(1, output.size());
                            Http2Frame reset = output.get(0);
                            assertEquals(Http2FrameType.RST_STREAM, reset.type());
                            assertEquals(2, reset.streamId());
                            assertEquals(4, reset.payloadLength());
                            assertEquals(increment == 0 ? Http2ErrorCode.PROTOCOL_ERROR : Http2ErrorCode.FLOW_CONTROL_ERROR, ByteBuffer.wrap(reset.payload(), reset.payloadOffset(), 4).getInt());
                        } finally {
                            free(output);
                        }
                        Http2ResetEvent error = findEvent(h.pipe.channelEvents(), Http2ResetEvent.class);
                        assertNotNull(error);
                        assertEquals(2, error.streamId());
                        assertEquals(increment == 0 ? Http2ErrorCode.PROTOCOL_ERROR : Http2ErrorCode.FLOW_CONTROL_ERROR, error.errorCode());
                        h.clearEvents();
                        h.promise(4, false, "following");
                        h.assertReserved(4);
                        h.healthy();
                    } else {
                        free(receiveAndOutBound(h.pipe));
                        Http2GoawayEvent error = findEvent(h.pipe.channelEvents(), Http2GoawayEvent.class);
                        assertNotNull(error);
                        assertEquals(Http2ErrorCode.PROTOCOL_ERROR, error.errorCode());
                    }
                }
            }
        });
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void reservedStreamsRejectDataBeforeResponseHeaders() throws Throwable {
        autoCloseNeta(manager -> {
            for (int length : new int[] { 0, 1 }) {
                try (Harness h = new Harness(manager)) {
                    h.promise(2, false, "reserved");
                    h.assertReserved(2);
                    free(receiveAndOutBound(h.pipe, Http2Frame.data(2, 0, new byte[length])));
                    Http2GoawayEvent error = findEvent(h.pipe.channelEvents(), Http2GoawayEvent.class);
                    assertNotNull(error);
                    assertEquals(Http2ErrorCode.PROTOCOL_ERROR, error.errorCode());
                    assertTrue(h.pipe.channelInbound().isEmpty());
                }
            }
        });
    }

    @Test
    public void localDataCannotOpenAPromisedStream() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.promise(2, false, "reserved");
                h.assertReserved(2);
                ByteBuf body = ascii("before headers");
                List<Http2Frame> output = sendAndOutBound(h.pipe, new DefaultLastHttpContent(body).streamId(2));
                try {
                    assertEquals(1, output.size());
                    assertEquals(Http2FrameType.RST_STREAM, output.get(0).type());
                    assertEquals(2, output.get(0).streamId());
                    assertEquals(Http2ErrorCode.PROTOCOL_ERROR, ByteBuffer.wrap(output.get(0).payload(), output.get(0).payloadOffset(), 4).getInt());
                    assertNull(h.state.getStream(2));
                    assertEquals(0, body.refCnt());
                } finally {
                    free(output);
                }

                h.promise(4, false, "next");
                h.assertReserved(4);
                h.openResponse(4);
                h.healthy();
            }
        });
    }

    @Test
    public void priorityAndResetWorkInEitherDirectionBeforeThePromisedResponse() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager)) {
                h.promise(2, false, "first");
                h.assertReserved(2);
                free(receiveAndOutBound(h.pipe, Http2Frame.priority(2, new byte[] { 0, 0, 0, 1, 7 })));
                Http2PriorityEvent priority = findEvent(h.pipe.channelEvents(), Http2PriorityEvent.class);
                assertNotNull(priority);
                assertEquals(2, priority.streamId());
                assertTrue(priority.isRemote());
                assertEquals(server ? Http2StreamState.RESERVED_LOCAL : Http2StreamState.RESERVED_REMOTE, h.state.getStream(2).state());

                byte[] cancel = ByteBuffer.allocate(4).putInt((int) Http2ErrorCode.CANCEL).array();
                free(receiveAndOutBound(h.pipe, Http2Frame.rstStream(2, cancel)));
                Http2ResetEvent remoteReset = findEvent(h.pipe.channelEvents(), Http2ResetEvent.class);
                assertNotNull(remoteReset);
                assertEquals(2, remoteReset.streamId());
                assertTrue(remoteReset.isRemote());

                h.promise(4, false, "next");
                h.assertReserved(4);
                h.pipe.channel().fireEvent(Http2PriorityEvent.class, new Http2PriorityEvent(4, 1, 8, false));
                h.pipe.channel().fireEvent(Http2ResetEvent.class, new Http2ResetEvent(4, Http2ErrorCode.CANCEL));
                h.pipe.channel().flush().get(5, TimeUnit.SECONDS);
                List<Http2Frame> outbound = receiveAndOutBound(h.pipe);
                try {
                    assertEquals(2, outbound.size());
                    assertEquals(Http2FrameType.PRIORITY, outbound.get(0).type());
                    assertEquals(4, outbound.get(0).streamId());
                    assertEquals(Http2FrameType.RST_STREAM, outbound.get(1).type());
                    assertEquals(4, outbound.get(1).streamId());
                    assertEquals(Http2ErrorCode.CANCEL, ByteBuffer.wrap(outbound.get(1).payload(), outbound.get(1).payloadOffset(), 4).getInt());
                } finally {
                    free(outbound);
                }
                h.healthy();
            }
        });
    }

    @Test
    public void reservedStreamsCannotHostNewPushesOrStartWithContinuation() throws Throwable {
        autoCloseNeta(manager -> {
            byte[] promise = { 0, 0, 0, 4, (byte) 0x82, (byte) 0x87, (byte) 0x84 };
            List<Http2Frame> input = new ArrayList<>();
            input.add(Http2Frame.pushPromise(2, Http2Flags.END_HEADERS, promise));
            input.add(Http2Frame.continuation(2, Http2Flags.END_HEADERS, new byte[0]));
            if (server) {
                input.add(Http2Frame.headers(2, Http2Flags.END_HEADERS, new byte[] { (byte) 0x88 }));
            }
            for (Http2Frame frame : input) {
                try (Harness h = new Harness(manager)) {
                    h.promise(2, false, "reserved");
                    h.assertReserved(2);
                    free(receiveAndOutBound(h.pipe, frame));
                    Http2GoawayEvent error = findEvent(h.pipe.channelEvents(), Http2GoawayEvent.class);
                    assertNotNull(error, "frame type " + frame.type());
                    assertEquals(Http2ErrorCode.PROTOCOL_ERROR, error.errorCode());
                    assertTrue(h.pipe.channelInbound().isEmpty());
                }
            }
        });
    }

    private final class Harness implements AutoCloseable {
        private final VirtualPipe         pipe;
        private final Http2DecoderContent state;
        private final HpackEncoder        hpack  = new HpackEncoder(4096);
        private final AtomicBoolean       paused = new AtomicBoolean();

        private Harness(NetManager manager) throws Throwable {
            Http2Settings settings = Http2Settings.defaultLocalSettings(server).enablePush(true).maxConcurrentStreams(1);
            pipe = openVirtualPipe(manager, ctx -> {
                ProtoConfig config = new ProtoConfig();
                config.setSndSlotSize(slots);
                config.setRcvSlotSize(slots);
                ctx.addLastEncoder("gate", config, (context, src, dst) -> {
                    while (!paused.get() && src.hasMore() && dst.hasSlot())
                        dst.offerMessage(src.takeMessage());
                    return ProtoStatus.Next;
                });
                ctx.addLast("h2", config, new Http2ObjectDuplex(server, settings));
            }, server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            state = pipe.channel().findProtoContext(Http2DecoderContent.class);
            free(receiveAndOutBound(pipe, Http2Frame.settings(0, ByteBuffer.allocate(6).putShort((short) 3).putInt(1).array())));
            if (server) {
                prepareHttp2ResponseEncoder(pipe, 1);
            } else {
                prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/parent");
            }
            free(receiveAndOutBound(pipe));
            clearEvents();
        }

        private void fill() throws Throwable {
            for (int id = 2; id <= 2048; id += 2) {
                promise(id, false, "initial");
                assertReserved(id);
            }
            healthy();
        }

        private void promise(int id, boolean split, String value) throws Throwable {
            HttpHeaders fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.com", ":path", "/pushed", "x-dictionary", value);
            try {
                if (server) {
                    pipe.channel().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, id, fields));
                    pipe.channel().flush().get(5, TimeUnit.SECONDS);
                    List<Http2Frame> output = receiveAndOutBound(pipe);
                    try {
                        assertTrue(output.stream().allMatch(frame -> frame.type() == Http2FrameType.PUSH_PROMISE || frame.type() == Http2FrameType.CONTINUATION), output.toString());
                    } finally {
                        free(output);
                    }
                    assertEquals(value, fields.getString("x-dictionary"));
                } else {
                    byte[] block = hpack.encode(fields);
                    int first = split ? 1 : block.length;
                    byte[] payload = ByteBuffer.allocate(4 + first).putInt(id).put(block, 0, first).array();
                    free(receiveAndIntBound(pipe, Http2Frame.pushPromise(1, split ? 0 : Http2Flags.END_HEADERS, payload)));
                    if (split) {
                        free(receiveAndIntBound(pipe, Http2Frame.continuation(1, Http2Flags.END_HEADERS, Arrays.copyOfRange(block, first, block.length))));
                    }
                }
            } finally {
                fields.release();
            }
        }

        private void assertReserved(int id) {
            assertNotNull(state.getStream(id), "missing reserved stream " + id);
            assertEquals(server ? Http2StreamState.RESERVED_LOCAL : Http2StreamState.RESERVED_REMOTE, state.getStream(id).state());
            Http2PushPromiseEvent event = findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class);
            if (!server) {
                assertNotNull(event);
                assertTrue(pipe.channelEvents().stream().anyMatch(e -> e.getData() instanceof Http2PushPromiseEvent && ((Http2PushPromiseEvent) e.getData()).promisedStreamId() == id));
            }
            clearEvents();
        }

        private void openResponse(int id) throws Throwable {
            if (server) {
                DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
                response.streamId(id);
                DefaultLastHttpHeaders end = new DefaultLastHttpHeaders();
                end.streamId(id);
                free(sendAndOutBound(pipe, response, end));
            } else {
                HttpHeaders fields = headers(":status", "200");
                try {
                    free(receiveAndIntBound(pipe, Http2Frame.headers(id, Http2Flags.END_HEADERS, hpack.encode(fields))));
                } finally {
                    fields.release();
                }
            }
        }

        private void reset(int id) throws Throwable {
            free(receiveAndOutBound(pipe, Http2Frame.rstStream(id, ByteBuffer.allocate(4).putInt((int) Http2ErrorCode.CANCEL).array())));
            clearEvents();
        }

        private void healthy() {
            assertFalse(pipe.channel().isClose());
            assertNull(findEvent(pipe.channelEvents(), Http2GoawayEvent.class));
            assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
            assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
        }

        private void clearEvents() {
            SoEvent event;
            while ((event = pipe.channelEvents().poll()) != null) {
                if (event.getData() instanceof AbstractHttp2Event) {
                    ((AbstractHttp2Event) event.getData()).release();
                }
            }
        }

        @Override
        public void close() throws Exception {
            pipe.channel().closeNow();
            // GOAWAY may have started cleanup on another thread; wait before checking released streams.
            pipe.channel().close().get(5, TimeUnit.SECONDS);
            for (int id = 1; id <= 4096; id++)
                assertNull(state.getStream(id));
            clearEvents();
            try {
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            } catch (Throwable failure) {
                throw new AssertionError(failure);
            }
        }
    }
}
