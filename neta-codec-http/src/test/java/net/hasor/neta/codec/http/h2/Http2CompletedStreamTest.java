/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.util.*;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0},slots={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2CompletedStreamTest extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { true, 1 }, new Object[] { true, 16 }, new Object[] { false, 1 }, new Object[] { false, 16 });
    }

    private final boolean server;
    private final int     slots;

    public Http2CompletedStreamTest(boolean server, int slots) {
        this.server = server;
        this.slots = slots;
    }

    @Test
    public void releasedStartLineDoesNotKeepItsConnectionOrStreamReachable() throws Throwable {
        ReleasedStartLine released = receiveAndReleaseStartLine();
        try {
            for (int attempt = 0; attempt < 20 && !released.detached(); attempt++) {
                System.gc();
                waitUntil(released::detached, 250);
            }

            released.owners.forEach((owner, reference) -> assertTrue(reference.refersTo(null), "released start line retains " + owner));
        } finally {
            // Keep the released object alive throughout every collection attempt.
            Reference.reachabilityFence(released.message);
        }
    }

    private ReleasedStartLine receiveAndReleaseStartLine() throws Throwable {
        try (Harness h = new Harness()) {
            if (!this.server) {
                h.sendMessage(1, true, false);
            }

            List<HttpObject> incoming = h.receiveHeaders(1, true, null);
            ReleasedStartLine released;
            try {
                HttpObject startLine = incoming.stream().filter(message -> message instanceof HttpRequest || message instanceof HttpResponse).findFirst().orElseThrow();
                Http2Stream stream = h.state.getStream(1);
                assertNotNull(stream);
                released = new ReleasedStartLine(startLine, Map.of("connection state", new WeakReference<>(h.state), "transport channel", new WeakReference<>(h.pipe.channel()), "stream", new WeakReference<>(stream)));
            } finally {
                free(incoming);
            }

            if (this.server) {
                h.sendMessage(1, false, false);
            }
            h.assertRetired(1);
            h.healthy();
            return released;
        }
    }

    private static final class ReleasedStartLine {
        private final HttpObject message;
        private final Map<String, WeakReference<?>> owners;

        private ReleasedStartLine(HttpObject message, Map<String, WeakReference<?>> owners) {
            this.message = message;
            this.owners = owners;
        }

        private boolean detached() {
            return this.owners.values().stream().allMatch(reference -> reference.refersTo(null));
        }

        public HttpObject getMessage() {
            return this.message;
        }

        public Map<String, WeakReference<?>> getOwners() {
            return this.owners;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof ReleasedStartLine other
                && java.util.Objects.equals(this.message, other.message)
                && java.util.Objects.equals(this.owners, other.owners);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.message);
            hash = 31 * hash + java.util.Objects.hashCode(this.owners);
            return hash;
        }

        @Override
        public String toString() {
            return "ReleasedStartLine[message=" + this.message + ", owners=" + this.owners + "]";
        }
    }

    @Test
    public void completedMessageRemainsTrackedWhileItsStartLineIsOwned() throws Throwable {
        try (Harness h = new Harness()) {
            if (!this.server) {
                h.sendMessage(1, true, false);
            }
            List<HttpObject> incoming = h.receiveHeaders(1, true, null);
            try {
                if (this.server) {
                    h.sendMessage(1, false, false);
                }
                assertEquals(Http2StreamState.CLOSED, h.state.getStream(1).state());
                assertFalse(h.state.getStream(1).isDeliveryFinished());
                assertTrue(h.state.getStream(1).isTerminalObjectPublished());
            } finally {
                free(incoming);
            }
            h.assertRetired(1);
            h.healthy();
        }
    }

    @Test
    public void closedStreamWithOwnedInputEmitsOnlyPriority() throws Throwable {
        try (Harness h = new Harness()) {
            if (!this.server) {
                h.sendMessage(1, true, false);
            }
            List<HttpObject> incoming = h.receiveHeaders(1, true, null);
            try {
                if (this.server) {
                    h.sendMessage(1, false, false);
                }
                assertEquals(Http2StreamState.CLOSED, h.state.getStream(1).state());
                ByteBuf lateBody = ascii("late");
                List<Http2Frame> output = sendAndOutBound(h.pipe, new DefaultLastHttpContent(lateBody).streamId(1));
                try {
                    assertTrue(output.stream().noneMatch(frame -> frame.streamId() == 1), "late DATA caused a wire frame on a closed stream");
                    assertEquals(0, lateBody.refCnt());
                    assertEquals(Http2StreamState.CLOSED, h.state.getStream(1).state());
                    assertFalse(h.state.getStream(1).isDeliveryFinished());
                } finally {
                    free(output);
                }

                h.pipe.channel().fireEvent(Http2PriorityEvent.class, new Http2PriorityEvent(1, 0, 8, false));
                h.pipe.channel().flush().get(5, java.util.concurrent.TimeUnit.SECONDS);
                output = receiveAndOutBound(h.pipe);
                try {
                    assertEquals(1, output.size());
                    assertEquals(Http2FrameType.PRIORITY, output.get(0).type());
                    assertEquals(1, output.get(0).streamId());
                } finally {
                    free(output);
                }
            } finally {
                free(incoming);
            }
            h.assertRetired(1);
            h.exchange(3, true);
            h.assertRetired(3);
            h.healthy();
        }
    }

    @Test
    public void promotedH2cStreamRetiresAfterItsResponse() throws Throwable {
        try (Harness h = new Harness()) {
            Http2ContextImpl bridge = Http2ContextImpl.require(h.context);
            bridge.openH2cUpgradeStream(1);
            if (this.server) {
                FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/");
                try {
                    bridge.promoteH2cRequest(request);
                    assertEquals(HttpVersion.HTTP_2_0, request.protocolVersion());
                    assertEquals(1, request.streamId());
                    h.sendMessage(1, false, false);
                } finally {
                    request.release();
                }
            } else {
                free(h.receiveHeaders(1, true, null));
            }
            h.assertRetired(1);
            h.exchange(3, true);
            h.assertRetired(3);
            h.healthy();
        }
    }

    @Test
    public void completedExchangesDoNotAccumulateStreamRecords() throws Throwable {
        try (Harness h = new Harness()) {
            for (int id = 1; id < 401; id += 2) {
                h.exchange(id, (id & 2) != 0);
                h.assertRetired(id);
                assertEquals(0, h.state.lastStreamId());
                assertEquals(-1, h.state.pollResponseStreamId());
            }
            h.healthy();
        }
    }

    @Test
    public void earlyResponseKeepsTheUnfinishedUpload() throws Throwable {
        try (Harness h = new Harness()) {
            if (this.server) {
                free(h.receiveHeaders(1, false, null));
                h.sendMessage(1, false, false);
                assertEquals(Http2StreamState.HALF_CLOSED_LOCAL, h.state.getStream(1).state());
                free(receiveAndIntBound(h.pipe, Http2Frame.data(1, Http2Flags.END_STREAM, new byte[0])));
            } else {
                h.sendStart(1, true);
                free(h.receiveHeaders(1, true, null));
                assertEquals(Http2StreamState.HALF_CLOSED_REMOTE, h.state.getStream(1).state());
                h.send(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(1));
            }
            h.assertRetired(1);
            h.exchange(3, false);
            h.assertRetired(3);
            h.healthy();
        }
    }

    @Test
    public void retiredStreamsKeepLateFrameAndDictionarySemantics() throws Throwable {
        try (Harness h = new Harness()) {
            h.exchange(1, false);
            h.assertRetired(1);
            byte[] late = h.block("late-dictionary-entry");
            int split = late.length / 2;
            List<HttpObject> ignored = receiveAndIntBound(h.pipe, Http2Frame.headers(1, Http2Flags.END_STREAM, Arrays.copyOf(late, split)));

            try {
                assertTrue(ignored.isEmpty());
            } finally {
                free(ignored);
            }
            ignored = receiveAndIntBound(h.pipe, Http2Frame.continuation(1, Http2Flags.END_HEADERS, Arrays.copyOfRange(late, split, late.length)));
            try {
                assertTrue(ignored.isEmpty());
            } finally {
                free(ignored);
            }
            free(receiveAndIntBound(h.pipe, Http2Frame.data(1, 0, new byte[16384])));
            free(receiveAndIntBound(h.pipe, Http2Frame.data(1, 0, new byte[16384])));
            List<Http2Frame> credit = receiveAndOutBound(h.pipe);
            try {
                assertEquals(32768, credit.stream().filter(f -> f.type() == Http2FrameType.WINDOW_UPDATE && f.streamId() == 0).mapToInt(f -> readHttp2Int31(f.payload(), f.payloadOffset())).sum());
                assertTrue(credit.stream().noneMatch(f -> f.type() == Http2FrameType.WINDOW_UPDATE && f.streamId() == 1));
            } finally {
                free(credit);
            }
            free(receiveAndIntBound(h.pipe, Http2Frame.windowUpdate(1, ByteBuffer.allocate(4).putInt(1).array())));
            free(receiveAndIntBound(h.pipe, priorityFrame(1, 0, 16, false)));
            free(receiveAndIntBound(h.pipe, Http2Frame.rstStream(1, ByteBuffer.allocate(4).putInt((int) Http2ErrorCode.CANCEL).array())));

            h.assertRetired(1);
            assertFalse(h.state.isIdleOnWire(1));
            assertFalse(h.state.isIdleStream(1));
            assertTrue(h.state.isIdleOnWire(5));
            if (!this.server) {
                h.sendMessage(5, true, false);
            }
            List<HttpObject> next = h.receiveHeaders(5, true, "late-dictionary-entry");
            try {
                assertTrue(next.stream().anyMatch(m -> m instanceof HttpHeaders && StringUtils.equals("late-dictionary-entry", ((HttpHeaders) m).getString("x-retirement"))));
            } finally {
                free(next);
            }
            if (this.server) {
                h.sendMessage(5, false, false);
            }

            h.assertRetired(5);
            assertFalse(h.state.isIdleOnWire(3));
            h.healthy();
        }
    }

    @Test
    public void blockedReceivePublicationAndBorrowedBodyKeepTheirOwners() throws Throwable {
        try (Harness h = new Harness()) {
            if (!this.server) {
                h.sendMessage(1, true, false);
            }
            free(h.receiveHeaders(1, false, null));
            if (this.server) {
                h.sendMessage(1, false, false);
            }
            ProtoQueue<Http2Frame> source = new ProtoQueue<>(2);
            ProtoQueue<HttpObject> output = new ProtoQueue<>(1);
            List<HttpObject> retained = new ArrayList<>();

            try {
                assertTrue(output.offerMessage(new DefaultLastHttpContent(ByteBuf.EMPTY)));
                assertTrue(source.offerMessage(Http2Frame.data(1, 0, new byte[16384])));
                assertTrue(source.offerMessage(Http2Frame.data(1, Http2Flags.END_STREAM, new byte[16384])));
                Http2ObjectDecoder decoder = new Http2ObjectDecoder(server, new Http2Settings());
                decoder.onMessage(h.context, source, output);

                assertEquals(Http2StreamState.CLOSED, h.state.getStream(1).state());
                assertFalse(h.state.getStream(1).isTerminalObjectPublished());
                output.clearAndRelease();
                decoder.onMessage(h.context, source, output);
                retained.add(output.takeMessage());
                assertNotNull(h.state.getStream(1));
                decoder.onMessage(h.context, source, output);
                retained.add(output.takeMessage());

                assertInstanceOf(LastHttpContent.class, retained.get(1));
                h.assertRetired(1);
                for (HttpObject item : retained)
                    assertEquals(16384, ((HttpContent) item).content().readableBytes());
                free(retained);
                retained.clear();
                assertTrue(waitUntil(() -> !h.pipe.channelOutbound().isEmpty(), 5000));
                List<Http2Frame> credit = receiveAndOutBound(h.pipe);
                try {
                    assertEquals(32768, credit.stream().filter(f -> f.type() == Http2FrameType.WINDOW_UPDATE && f.streamId() == 0).mapToInt(f -> readHttp2Int31(f.payload(), f.payloadOffset())).sum());
                    assertTrue(credit.stream().noneMatch(f -> f.type() == Http2FrameType.WINDOW_UPDATE && f.streamId() == 1));
                } finally {
                    free(credit);
                }
                h.exchange(3, true);
                h.assertRetired(3);
                h.healthy();
            } finally {
                source.clearAndRelease();
                output.clearAndRelease();
                free(retained);
            }
        }
    }

    private final class Harness implements AutoCloseable {
        final NetManager   manager     = new NetManager();
        final HpackEncoder peerEncoder = new HpackEncoder(4096);
        final VirtualPipe  pipe;
        ProtoContext        context;
        Http2DecoderContent state;

        private Harness() throws Throwable {
            ProtoConfig config = new ProtoConfig();
            config.setRcvSlotSize(slots);
            config.setSndSlotSize(slots);
            this.pipe = openVirtualPipe(this.manager, ctx -> ctx.addLast("h2", config, new Http2ObjectDuplex(server) {
                @Override
                public void onInit(String name, int rcv, int snd, ProtoContext context) throws Throwable {
                    super.onInit(name, rcv, snd, context);
                    Harness.this.context = context;
                    state = context.context(Http2DecoderContent.class);
                }
            }), VrtSoConfig.asServer());
            free(receiveAndOutBound(this.pipe, Http2Frame.settings(0, new byte[0])));
        }

        private void exchange(int id, boolean staged) throws Throwable {
            if (!server) {
                this.sendMessage(id, true, staged);
            }
            List<HttpObject> incoming = this.receiveHeaders(id, true, null);
            try {
                assertTrue(incoming.stream().anyMatch(m -> server ? m instanceof HttpRequest : m instanceof HttpResponse));
                assertTrue(incoming.stream().anyMatch(m -> m instanceof LastHttpContent));
            } finally {
                free(incoming);
            }
            if (server) {
                this.sendMessage(id, false, staged);
            }
        }

        private byte[] block(String extra) {
            HttpHeaders fields = server ? headers(":method", "POST", ":scheme", "https", ":authority", "example.test", ":path", "/") : headers(":status", "200");
            try {
                if (extra != null) {
                    fields.addHeader("x-retirement", extra);
                }
                return this.peerEncoder.encode(fields);
            } finally {
                fields.release();
            }
        }

        private List<HttpObject> receiveHeaders(int id, boolean end, String extra) {
            return receiveAndIntBound(this.pipe, Http2Frame.headers(id, Http2Flags.END_HEADERS | (end ? Http2Flags.END_STREAM : 0), this.block(extra)));
        }

        private void sendStart(int id, boolean request) throws Throwable {
            this.send((request ? new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/").scheme("https") : new DefaultHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK)).streamId(id));
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            if (request) {
                headers.addHeader("host", "example.test");
            }
            this.send(headers.streamId(id));
        }

        private void sendMessage(int id, boolean request, boolean staged) throws Throwable {
            if (staged) {
                this.sendStart(id, request);
                this.send(new DefaultLastHttpContent(ByteBuf.EMPTY).streamId(id));
            } else {
                HttpObject message;
                if (request) {
                    FullHttpRequest value = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/");
                    value.scheme("https");
                    value.addHeader("host", "example.test");
                    message = value;
                } else {
                    message = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
                }
                this.send(message.streamId(id));
            }
        }

        private void send(HttpObject message) throws Throwable {
            free(sendAndOutBound(this.pipe, message));
        }

        private void assertRetired(long id) throws InterruptedException {
            assertTrue(waitUntil(() -> {
                synchronized (this.pipe.channel()) {
                    return this.state.getStream(id) == null;
                }
            }, 5000), "completed stream retained: " + id);
            assertNull(this.state.getStream(id), "completed stream retained: " + id);
        }

        private void healthy() {
            assertTrue(this.pipe.channelInboundErrors().isEmpty(), this.pipe.channelInboundErrors().toString());
            assertTrue(this.pipe.channelOutboundErrors().isEmpty(), this.pipe.channelOutboundErrors().toString());
            assertFalse(this.pipe.channel().isClose());
        }

        @Override
        public void close() throws Exception {
            this.pipe.channel().closeNow();
            this.manager.shutdown();
            free(drainQueue(this.pipe.channelInbound()));
            free(drainQueue(this.pipe.channelOutbound()));
        }
    }
}
