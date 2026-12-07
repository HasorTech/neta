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
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "oneSlot={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2ControlBacklogTest extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean oneSlot;

    public Http2ControlBacklogTest(boolean oneSlot) {
        this.oneSlot = oneSlot;
    }

    @Test
    public void blockedPingFloodHasBoundedAdmissionInBothRoles() throws Throwable {
        flood(false, false);
    }

    @Test
    public void blockedSettingsFloodHasBoundedAdmissionInBothRoles() throws Throwable {
        flood(true, false);
    }

    @Test
    public void alternatingControlsShareOneAdmissionBudget() throws Throwable {
        flood(false, true);
    }

    private void flood(boolean settings, boolean mixed) throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean server : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager, server)) {
                    h.paused.set(true);
                    for (int i = 0; i < 2048 && !h.pipe.channel().isClose(); i++) {
                        h.receive(settings || mixed && (i & 1) == 0 ? Http2Frame.settings(0, new byte[0]) : Http2Frame.ping(0, ByteBuffer.allocate(8).putLong(i).array()));
                    }
                    h.assertOverflow();
                }
            }
        });
    }

    @Test
    public void blockedStreamErrorsCannotAccumulateUnboundedResets() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean server : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager, server)) {
                    if (!server) {
                        for (int id = 1; id < 4096; id += 2)
                            prepareHttp2ResponseDecoder(h.pipe, id, HttpMethod.GET, "/");
                    }
                    h.paused.set(true);
                    HpackEncoder encoder = new HpackEncoder(4096);
                    for (int id = 1; id < 4096 && !h.pipe.channel().isClose(); id += 2) {
                        HttpHeaders fields = server ? headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/", "Bad", "value") : headers(":status", "200", "Bad", "value");
                        try {
                            encoder.beginEncode();
                            fields.forEachHeader(encoder::encodeHeaderDirect);
                            h.receive(Http2Frame.headers(id, 5, Arrays.copyOf(encoder.encodedBuffer(), encoder.encodedLength())));
                        } finally {
                            fields.release();
                        }
                    }
                    h.assertOverflow();
                }
            }
        });
    }

    @Test
    public void peerResetSuppressesQueuedBadRequestResponse() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager, true)) {
                h.paused.set(true);
                for (int i = 0; i < 64; i++) {
                    h.receive(Http2Frame.ping(0, ByteBuffer.allocate(8).putLong(i).array()));
                }

                HpackEncoder peer = new HpackEncoder(4096);
                HttpHeaders invalid = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/", "Bad", "value");
                try {
                    peer.beginEncode();
                    invalid.forEachHeader(peer::encodeHeaderDirect);
                    h.receive(Http2Frame.headers(1, Http2Flags.END_HEADERS, Arrays.copyOf(peer.encodedBuffer(), peer.encodedLength())));
                } finally {
                    invalid.release();
                }

                assertTrue(h.pipe.channelOutbound().isEmpty());
                byte[] cancel = ByteBuffer.allocate(4).putInt((int) Http2ErrorCode.CANCEL).array();
                h.receive(Http2Frame.rstStream(1, cancel));
                Http2ResetEvent reset = findEvent(h.pipe.channelEvents(), Http2ResetEvent.class);
                assertNotNull(reset);
                assertTrue(reset.isRemote());
                assertEquals(Http2ErrorCode.CANCEL, reset.errorCode());

                h.paused.set(false);
                h.pipe.channel().flush().get(5, TimeUnit.SECONDS);
                assertTrue(waitUntil(() -> h.pipe.channelOutbound().size() >= 64, 1000));
                List<Http2Frame> outbound = receiveAndOutBound(h.pipe);
                try {
                    assertEquals(64, outbound.size());
                    for (Http2Frame frame : outbound) {
                        assertEquals(Http2FrameType.PING, frame.type());
                        assertTrue(Http2Flags.ack(frame.flags()));
                    }
                } finally {
                    free(outbound);
                }

                prepareHttp2ResponseEncoder(h.pipe, 3);
                assertFalse(h.pipe.channel().isClose());
                assertNull(findEvent(h.pipe.channelEvents(), Http2GoawayEvent.class));
                long resetCount = h.pipe.channelEvents().stream().filter(event -> event.getData() instanceof Http2ResetEvent).count();
                assertEquals(1, resetCount);
            }
        });
    }

    @Test
    public void queuedPromisesHaveACombinedCountLimitAndDoNotOwnSourceHeaders() throws Throwable {
        promises(2048, 0);
    }

    @Test
    public void queuedPromiseFieldsHaveAByteWeightLimit() throws Throwable {
        promises(64, 32768);
    }

    private void promises(int count, int valueLength) throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager, true)) {
                prepareHttp2ResponseEncoder(h.pipe, 1);
                h.paused.set(true);
                if (valueLength == 0) {
                    for (int i = 0; i < 128; i++)
                        h.receive(Http2Frame.ping(0, new byte[8]));
                }
                HttpHeaders source = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/pushed", "x-weight", "v".repeat(valueLength));
                try {
                    for (int i = 1; i <= count && !h.pipe.channel().isClose(); i++) {
                        h.pipe.channel().fireEvent(Http2PushPromiseEvent.class, new Http2PushPromiseEvent(1, i * 2L, source));
                    }
                    h.assertOverflow();
                    assertEquals("v".repeat(valueLength), source.getString("x-weight"));
                    assertEquals("GET", source.getString(":method"));
                } finally {
                    source.release();
                }
            }
        });
    }

    @Test
    public void resumedAcknowledgmentsPreservePayloadsCardinalityAndReusableBudget() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean server : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager, server)) {
                    for (int round = 0; round < 24; round++) {
                        h.paused.set(true);
                        for (int i = 0; i < 64; i++) {
                            h.receive(Http2Frame.ping(0, ByteBuffer.allocate(8).putLong(round * 64L + i).array()));
                            h.receive(Http2Frame.settings(0, new byte[0]));
                        }
                        assertFalse(h.pipe.channel().isClose());
                        h.paused.set(false);
                        h.pipe.channel().flush().get(5, TimeUnit.SECONDS);
                        assertTrue(waitUntil(() -> h.pipe.channelOutbound().size() == 128, 1000));
                        List<Http2Frame> frames = receiveAndOutBound(h.pipe);
                        try {
                            int pings = 0;
                            int settings = 0;

                            for (Http2Frame frame : frames) {
                                assertTrue(Http2Flags.ack(frame.flags()));
                                if (frame.type() == Http2FrameType.PING) {
                                    assertEquals(round * 64L + pings++, ByteBuffer.wrap(frame.payload(), frame.payloadOffset(), 8).getLong());
                                } else {
                                    assertEquals(Http2FrameType.SETTINGS, frame.type());
                                    assertEquals(0, frame.payloadLength());
                                    settings++;
                                }
                            }

                            assertEquals(64, pings);
                            assertEquals(64, settings);
                        } finally {
                            free(frames);
                        }
                    }
                    assertFalse(h.pipe.channel().isClose());
                    assertNull(findEvent(h.pipe.channelEvents(), Http2GoawayEvent.class));
                }
            }
        });
    }

    @Test
    public void encoderAndDecoderControlsShareTheExactCountBoundary() {
        Http2DecoderContent connection = new Http2DecoderContent(true, null);
        Http2EncoderContent encoder = new Http2EncoderContent(true);

        try {
            for (int i = 0; i < 512; i++)
                connection.offerPingAck(new byte[8]);
            for (int i = 0; i < 256; i++)
                connection.markSettingsAckPending();
            for (int i = 0; i < 256; i++)
                encoder.offerControl(connection, Http2Frame.rstStream(i * 2 + 1, new byte[4]));

            assertFalse(connection.controlOverflow());

            assertEquals(Http2ErrorCode.ENHANCE_YOUR_CALM, assertThrows(HttpProtocolConnectionException.class, () -> connection.offerPingAck(new byte[8])).errorCode());
            assertTrue(connection.controlOverflow());
        } finally {
            encoder.release();
            connection.releaseAll();
        }
    }

    @Test
    public void retainedArrayWeightHasAnExactBoundaryAndIsReusable() {
        Http2DecoderContent connection = new Http2DecoderContent(true, null);
        Http2EncoderContent encoder = new Http2EncoderContent(true);

        try {
            Http2Frame retained = new Http2Frame(Http2FrameType.GOAWAY, 0, 0, new byte[1024 * 1024 - 64], 0, 8);
            for (int i = 0; i < 4; i++) {
                encoder.offerControl(connection, retained);
                assertSame(retained, encoder.pollControl(connection));
            }
            encoder.offerControl(connection, retained);
            assertEquals(Http2ErrorCode.ENHANCE_YOUR_CALM, assertThrows(HttpProtocolConnectionException.class, connection::markSettingsAckPending).errorCode());
        } finally {
            encoder.release();
            connection.releaseAll();
        }
    }

    @Test
    public void discardedWindowUpdatesReturnBudgetWithoutRestoringRetiredStreamCredit() {
        Http2DecoderContent connection = new Http2DecoderContent(true, null);
        try {
            Http2Stream stream = connection.getOrCreateStream(1);
            stream.state(Http2StreamState.OPEN);
            connection.receiveConnectionBytes(32767);
            connection.receiveStreamBytes(stream, 32767);
            for (int i = 0; i < 1022; i++)
                connection.offerPingAck(new byte[8]);

            assertTrue(connection.consumeReceivedBytes(stream, 32767));
            assertFalse(stream.tryReceiveBytes(32769));
            assertEquals(Http2ErrorCode.FLOW_CONTROL_ERROR, assertThrows(HttpProtocolConnectionException.class, () -> connection.receiveConnectionBytes(65535)).errorCode());
            connection.closeStream(1);

            assertEquals(0, connection.pollPendingWindowUpdate().streamId());
            assertNull(connection.pollPendingWindowUpdate());
            assertFalse(stream.tryReceiveBytes(32769));
            assertTrue(stream.tryReceiveBytes(32768));
            connection.receiveConnectionBytes(65535);
            for (int i = 0; i < 1022; i++)
                assertNotNull(connection.pollPendingPingAck());
            for (int i = 0; i < 1024; i++)
                connection.markSettingsAckPending();
            for (int i = 0; i < 1024; i++)
                assertTrue(connection.consumeSettingsAck());

            assertFalse(connection.consumeSettingsAck());
            assertFalse(connection.controlOverflow());
        } finally {
            connection.releaseAll();
        }
    }

    @Test
    public void encoderCloseReleasesOwnedPromiseFields() {
        Http2DecoderContent connection = new Http2DecoderContent(true, null);
        Http2EncoderContent encoder = new Http2EncoderContent(true);
        HttpHeaders source = headers("x-field", "owned");
        HttpHeaders owned = new DefaultHttpHeaders().appendHeaders(source);

        try {
            encoder.offerControl(connection, new Http2EncoderContent.PendingPush(1, 2, owned));
            encoder.release();

            assertNull(owned.getString("x-field"));
            assertEquals("owned", source.getString("x-field"));
            encoder.release();
        } finally {
            encoder.release();
            connection.releaseAll();
            source.release();
        }
    }

    @Test
    public void releasedBodyCreditCannotOverflowTheControlBudgetSilently() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager, true)) {
                HttpHeaders fields = headers(":method", "POST", ":scheme", "https", ":authority", "example.test", ":path", "/");
                try {
                    h.receive(Http2Frame.headers(1, Http2Flags.END_HEADERS, encodeHeaders(fields)));
                } finally {
                    fields.release();
                }
                List<HttpObject> body = receiveAndIntBound(h.pipe, Http2Frame.data(1, 0, new byte[32767]));
                try {
                    assertEquals(1, body.size());
                    ByteBuf payload = ((HttpContent) body.get(0)).content();
                    h.paused.set(true);
                    synchronized (h.pipe.channel()) {
                        Http2DecoderContent connection = h.pipe.channel().findProtoContext(Http2DecoderContent.class);
                        for (int i = 0; i < 1024; i++)
                            connection.offerPingAck(new byte[8]);
                    }
                    body.get(0).release();

                    h.assertOverflow();
                    assertTrue(payload.isFree());
                } finally {
                    free(body);
                }
            }
        });
    }

    private final class Harness implements AutoCloseable {
        private final AtomicBoolean paused = new AtomicBoolean();
        private final VirtualPipe   pipe;

        private Harness(NetManager manager, boolean server) throws Throwable {
            pipe = openVirtualPipe(manager, ctx -> {
                ProtoConfig limits = new ProtoConfig();
                limits.setSndSlotSize(oneSlot ? 1 : 16);
                ctx.addLastEncoder("gate", limits, (context, src, dst) -> {
                    while (!paused.get() && src.hasMore() && dst.hasSlot())
                        dst.offerMessage(src.takeMessage());
                    return ProtoStatus.Next;
                });
                ctx.addLast("h2", limits, new Http2ObjectDuplex(server));
            }, server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            receive(Http2Frame.settings(0, new byte[0]));
            pipe.channel().flush().get(5, TimeUnit.SECONDS);
            free(receiveAndOutBound(pipe));
        }

        private void receive(Http2Frame frame) throws Throwable {
            free(receiveAndIntBound(pipe, frame));
        }

        private void assertOverflow() throws Exception {
            assertTrue(waitUntil(() -> pipe.channel().isClose(), 1000), "control flood left connection open");
            Http2GoawayEvent error = findEvent(pipe.channelEvents(), Http2GoawayEvent.class);
            assertNotNull(error, "missing local resource error");
            assertEquals(Http2ErrorCode.ENHANCE_YOUR_CALM, error.errorCode());
            assertFalse(error.isRemote());
            pipe.channel().close().get(5, TimeUnit.SECONDS);
        }

        @Override
        public void close() throws Exception {
            pipe.channel().closeNow();
            try {
                free(drainQueue(pipe.channelInbound()));
                free(drainQueue(pipe.channelOutbound()));
            } catch (Throwable failure) {
                throw new AssertionError(failure);
            }

            assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
            assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
        }
    }
}
