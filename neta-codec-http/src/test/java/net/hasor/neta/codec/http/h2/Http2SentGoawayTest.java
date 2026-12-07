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
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "slots={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class Http2SentGoawayTest extends AbstractHttp2Test {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { 1 }, new Object[] { 16 });
    }

    private final int slots;

    public Http2SentGoawayTest(int slots) {
        this.slots = slots;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ignoredRequestsAndPromisesStillUpdateTheCompressionDictionary() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean server : new boolean[] { false, true }) {
                for (boolean split : new boolean[] { false, true }) {
                    try (Harness h = new Harness(manager, server)) {
                        h.goaway(server ? 1 : 0);
                        h.ignoredHeaders(split);
                        h.following();
                        h.healthy();
                    }
                }
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sentGoawayDuringContinuationDiscardsTheUnpublishedStream() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean server : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager, server)) {
                    h.ignoredHeaders(true, true);
                    h.following();
                    h.healthy();
                }
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ignoredDataReturnsOnlyConnectionCredit() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean server : new boolean[] { false, true }) {
                try (Harness h = new Harness(manager, server)) {
                    h.goaway(server ? 1 : 0);
                    h.ignoredHeaders(false);
                    long restored = 0;
                    for (int i = 0; i < 4; i++) {
                        List<Http2Frame> frames = receiveAndOutBound(h.pipe, Http2Frame.data(h.ignoredId(), 0, new byte[16384]));
                        try {
                            for (Http2Frame frame : frames) {
                                assertEquals(Http2FrameType.WINDOW_UPDATE, frame.type());
                                assertEquals(0, frame.streamId());
                                restored += ByteBuffer.wrap(frame.payload(), frame.payloadOffset(), 4).getInt();
                            }
                        } finally {
                            free(frames);
                        }
                    }
                    assertEquals(65536, restored);
                    h.following();
                    h.healthy();
                }
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ignoredStreamSignalsDoNotPublishEventsOrFailTheConnection() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager, true)) {
                h.goaway(1);
                for (Http2Frame signal : new Http2Frame[] { Http2Frame.rstStream(3, new byte[4]), Http2Frame.priority(3, new byte[5]), Http2Frame.windowUpdate(3, ByteBuffer.allocate(4).putInt(1).array()) }) {
                    List<Http2Frame> output = receiveAndOutBound(h.pipe, signal);
                    try {
                        assertTrue(output.isEmpty(), output.toString());
                    } finally {
                        free(output);
                    }
                }

                assertTrue(h.pipe.channelEvents().isEmpty(), h.pipe.channelEvents().toString());
                assertNull(h.state.getStream(3));
                h.healthy();
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sentLimitCannotIncreaseOrForgetAnAlreadyPublishedRequest() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager, true)) {
                h.goaway(Integer.MAX_VALUE);
                h.goaway(1);
                for (long invalid : new long[] { 3, 0 }) {
                    h.pipe.channel().fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, invalid, 0, new byte[0]));
                    h.pipe.channel().flush().get(5, TimeUnit.SECONDS);
                    List<Http2Frame> frames = receiveAndOutBound(h.pipe);
                    try {
                        assertTrue(frames.isEmpty(), "invalid GOAWAY was emitted");
                    } finally {
                        free(frames);
                    }
                    assertFalse(h.pipe.channelInboundErrors().isEmpty(), "local misuse must be reported");
                    h.pipe.channelInboundErrors().clear();
                }
                h.healthy();
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ignoredHeadersStillFailForInvalidCompression() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager, true)) {
                h.goaway(1);
                h.pipe.channel().receiveData(Http2Frame.headers(3, 5, new byte[] { (byte) 0x80 }));
                assertGoAway(h.pipe, 1, Http2ErrorCode.COMPRESSION_ERROR, null);
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ignoredFieldsOnlyRequireHpackProcessing() throws Throwable {
        autoCloseNeta(manager -> {
            for (boolean server : new boolean[] { false, true }) {
                for (boolean split : new boolean[] { false, true }) {
                    try (Harness h = new Harness(manager, server)) {
                        h.goaway(server ? 1 : 0);
                        h.ignoredHeaders(split, false, true);
                        h.following();
                        h.healthy();
                    }
                }
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ignoredFieldsStillEnforceTheHeaderListLimit() throws Throwable {
        autoCloseNeta(manager -> {
            try (Harness h = new Harness(manager, true, 512)) {
                h.goaway(1);
                HttpHeaders fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/", "x-note", "a".repeat(512));
                try {
                    h.pipe.channel().receiveData(Http2Frame.headers(3, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, h.peer.encode(fields)));
                    assertGoAway(h.pipe, 1, Http2ErrorCode.ENHANCE_YOUR_CALM, null);
                } finally {
                    fields.release();
                }
            }
        });
    }

    private final class Harness implements AutoCloseable {
        private final boolean             server;
        private final VirtualPipe         pipe;
        private final Http2DecoderContent state;
        private final HpackEncoder        peer = new HpackEncoder(4096);

        private Harness(NetManager manager, boolean server) throws Throwable {
            this(manager, server, Http2Settings.defaultLocalSettings(server).maxHeaderListSize());
        }

        private Harness(NetManager manager, boolean server, long maxHeaderListSize) throws Throwable {
            this.server = server;
            pipe = openVirtualPipe(manager, ctx -> {
                ProtoConfig config = new ProtoConfig();
                config.setRcvSlotSize(slots);
                config.setSndSlotSize(slots);
                ctx.addLast("h2", config, new Http2ObjectDuplex(server, Http2Settings.defaultLocalSettings(server).enablePush(true).maxHeaderListSize(maxHeaderListSize)));
            }, server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            state = pipe.channel().findProtoContext(Http2DecoderContent.class);
            free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
            if (server) {
                HttpHeaders fields = headers(":method", "POST", ":scheme", "https", ":authority", "example.test", ":path", "/", "content-length", "0");
                try {
                    free(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_HEADERS, peer.encode(fields))));
                } finally {
                    fields.release();
                }
            } else {
                prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
            }
            free(receiveAndOutBound(pipe));
            clearEvents();
        }

        private long ignoredId() {
            return server ? 3 : 2;
        }

        private void goaway(long last) throws Throwable {
            pipe.channel().fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, last, 0, new byte[0]));
            pipe.channel().flush().get(5, TimeUnit.SECONDS);
            List<Http2Frame> output = receiveAndOutBound(pipe);
            try {
                assertEquals(1, output.size());
                assertEquals(Http2FrameType.GOAWAY, output.get(0).type());
                assertEquals(last, ByteBuffer.wrap(output.get(0).payload()).getInt());
            } finally {
                free(output);
            }
            clearEvents();
        }

        private void ignoredHeaders(boolean split) throws Throwable {
            this.ignoredHeaders(split, false);
        }

        private void ignoredHeaders(boolean split, boolean shutdownDuringHeader) throws Throwable {
            this.ignoredHeaders(split, shutdownDuringHeader, false);
        }

        private void ignoredHeaders(boolean split, boolean shutdownDuringHeader, boolean includeEmptyFieldName) throws Throwable {
            HttpHeaders fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/ignored");
            byte[] block;
            try {
                this.peer.beginEncode();
                fields.forEachHeader(this.peer::encodeHeaderDirect);
                if (includeEmptyFieldName) {
                    // A literal field can decode at the HPACK layer even if HTTP cannot deliver it.
                    this.peer.encodeHeaderDirect("", "discarded");
                }
                this.peer.encodeHeaderDirect("x-dictionary", "ignored-entry");
                block = Arrays.copyOf(this.peer.encodedBuffer(), this.peer.encodedLength());
            } finally {
                fields.release();
            }
            int first = split ? 1 : block.length;
            long owner = server ? 3 : 1;
            int flags = split ? 0 : Http2Flags.END_HEADERS;
            Http2Frame frame = server ? Http2Frame.headers(3, flags | Http2Flags.END_STREAM, Arrays.copyOf(block, first)) : Http2Frame.pushPromise(1, flags, ByteBuffer.allocate(4 + first).putInt(2).put(block, 0, first).array());
            List<HttpObject> messages = receiveAndIntBound(pipe, frame);

            try {
                assertTrue(messages.isEmpty(), "excluded request was published");
            } finally {
                free(messages);
            }
            if (split) {
                if (shutdownDuringHeader) {
                    assertNotNull(state.getStream(ignoredId()));
                    goaway(server ? 1 : 0);
                    assertNull(state.getStream(ignoredId()));
                }
                messages = receiveAndIntBound(pipe, Http2Frame.continuation(owner, Http2Flags.END_HEADERS, Arrays.copyOfRange(block, first, block.length)));
                try {
                    assertTrue(messages.isEmpty(), "excluded request was published");
                } finally {
                    free(messages);
                }
            }

            assertNull(state.getStream(ignoredId()), "excluded stream retained");
            assertNull(findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class));
            assertTrue(pipe.channelOutbound().isEmpty());
        }

        private void following() throws Throwable {
            HttpHeaders fields = server ? headers("x-dictionary", "ignored-entry") : headers(":status", "200", "x-dictionary", "ignored-entry");
            try {
                List<HttpObject> messages = receiveAndIntBound(pipe, Http2Frame.headers(1, 5, peer.encode(fields)));
                try {
                    assertTrue(messages.stream().anyMatch(message -> message instanceof HttpHeaders && StringUtils.equals("ignored-entry", ((HttpHeaders) message).getString("x-dictionary"))));
                } finally {
                    free(messages);
                }
            } finally {
                fields.release();
            }
        }

        private void clearEvents() {
            SoEvent event;
            while ((event = pipe.channelEvents().poll()) != null) {
                if (event.getData() instanceof AbstractHttp2Event) {
                    ((AbstractHttp2Event) event.getData()).release();
                }
            }
        }

        private void healthy() {
            assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
            assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
            assertFalse(pipe.channel().isClose(), "channel closed; events=" + pipe.channelEvents());
        }

        @Override
        public void close() throws Exception {
            pipe.channel().closeNow();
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
