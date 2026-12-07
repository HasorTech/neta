/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("roles")
public class Http2EncoderBackpressureTest extends AbstractHttp2Test {
    public static Collection<Object[]> roles() {
        return Arrays.asList(new Object[] { true }, new Object[] { false });
    }

    private final boolean server;

    public Http2EncoderBackpressureTest(boolean server) {
        this.server = server;
    }

    @Test
    public void pausedBodyStillConsumesSourceCapacityAndReleasesOnClose() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                h.connection().applyRemoteSetting(Http2Settings.SETTINGS_INITIAL_WINDOW_SIZE, 0);
                ByteBuf body = ascii("abc");
                assertTrue(h.src.offerMessage(message(body, false)));
                for (int i = 0; i < 5; i++) {
                    h.run();
                    h.dst.clearAndRelease();
                }

                assertFalse(h.src.hasMore());
                assertFalse(h.src.hasSlot());
                assertFalse(body.isFree());
                HttpObject rejected = message(ByteBuf.EMPTY, false);
                try {
                    assertFalse(h.src.offerMessage(rejected));
                } finally {
                    rejected.release();
                }
                h.connection().incrementSendWindow(1, 1);
                h.run();
                Http2Frame data = h.dst.takeMessage();
                assertEquals(Http2FrameType.DATA, data.type());
                assertEquals("a", new String(data.payload(), data.payloadOffset(), data.payloadLength(), StandardCharsets.US_ASCII));
                assertFalse(body.isFree());
                assertFalse(h.src.hasSlot());
                h.pipe.channel().closeNow();

                assertTrue(body.isFree());
                assertTrue(h.src.hasSlot());
            }
        });
    }

    @Test
    public void smallerPeerFrameLimitAppliesToRemainingHeadersAndQueuedData() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                h.connection().applyRemoteSetting(Http2Settings.SETTINGS_MAX_FRAME_SIZE, 32768);
                String largeHeader = "v".repeat(85000);
                ByteBuf body = ascii("b".repeat(40000));
                HttpObject message = message(body, false);
                ((HttpHeaders) message).addHeader("x-large", largeHeader);
                assertTrue(h.src.offerMessage(message));

                ByteArrayOutputStream block = new ByteArrayOutputStream();
                int dataBytes = 0;
                boolean started = false;
                boolean endHeaders = false;
                boolean acknowledged = false;
                boolean endStream = false;

                for (int i = 0; i < 20 && !endStream; i++) {
                    h.run();
                    Http2Frame frame = h.dst.takeMessage();
                    assertNotNull(frame);
                    if (!started && frame.type() != Http2FrameType.HEADERS) {
                        assertEquals(0, frame.streamId());
                        continue;
                    }
                    if (!started) {
                        assertEquals(32768, frame.payloadLength());
                        assertFalse(Http2Flags.endHeaders(frame.flags()));
                        block.write(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                        started = true;

                        // Apply the peer setting while the one-slot encoder still owns the rest of the field block.
                        h.connection().applyRemoteSetting(Http2Settings.SETTINGS_MAX_FRAME_SIZE, 16384);
                        h.connection().markSettingsAckPending();
                        continue;
                    }

                    assertTrue(frame.payloadLength() <= 16384);
                    if (!endHeaders) {
                        assertEquals(Http2FrameType.CONTINUATION, frame.type());
                        assertEquals(1, frame.streamId());
                        block.write(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                        endHeaders = Http2Flags.endHeaders(frame.flags());
                    } else if (!acknowledged) {
                        assertEquals(Http2FrameType.SETTINGS, frame.type());
                        assertEquals(Http2Flags.ACK, frame.flags());
                        assertEquals(0, frame.streamId());
                        assertEquals(0, frame.payloadLength());
                        acknowledged = true;
                    } else {
                        assertEquals(Http2FrameType.DATA, frame.type());
                        assertEquals(1, frame.streamId());
                        dataBytes += frame.payloadLength();
                        endStream = Http2Flags.endStream(frame.flags());
                    }
                }

                assertTrue(acknowledged);
                assertTrue(endStream);
                assertEquals(40000, dataBytes);
                byte[] compressed = block.toByteArray();
                HttpHeaders decoded = new HpackDecoder(4096, 131072).decode(compressed, 0, compressed.length);
                try {
                    assertEquals(largeHeader, decoded.getString("x-large"));
                } finally {
                    decoded.release();
                }
                h.run();
                assertTrue(body.isFree());
            }
        });
    }

    @Test
    public void oneSlotResumesHeaderBlocksDataAndTrailersWithoutInterleavingPing() throws Throwable {
        autoCloseNeta(neta -> {
            try (Harness h = new Harness(neta)) {
                ByteBuf body = ascii("b".repeat(40000));
                HttpObject message = message(body, true);
                ((HttpHeaders) message).addHeader("x-large", "v".repeat(40000));
                h.src.offerMessage(message);
                HpackDecoder decoder = new HpackDecoder(4096, 131072);
                ByteArrayOutputStream block = new ByteArrayOutputStream();
                ByteArrayOutputStream content = new ByteArrayOutputStream();
                int blocks = 0;
                int ping = 0;
                boolean ended = false;
                boolean inHeaders = false;
                boolean pingQueued = false;

                for (int i = 0; i < 32 && (!body.isFree() || h.state().hasOpenHeaderBlock()); i++) {
                    h.run();
                    if (!h.dst.hasMore()) {
                        assertTrue(body.isFree(), "only the completed input may need a final cleanup pass");
                        break;
                    }

                    assertEquals(1, h.dst.queueSize());
                    Http2Frame frame = h.dst.takeMessage();
                    if (inHeaders) {
                        assertEquals(Http2FrameType.CONTINUATION, frame.type());
                    }
                    if (frame.type() == Http2FrameType.HEADERS || frame.type() == Http2FrameType.CONTINUATION) {
                        if (!pingQueued) {
                            assertFalse(Http2Flags.endHeaders(frame.flags()));
                            h.connection().offerPingAck(new byte[8]);
                            pingQueued = true;
                        }
                        block.write(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                        inHeaders = !Http2Flags.endHeaders(frame.flags());
                        if (!inHeaders) {
                            byte[] bytes = block.toByteArray();
                            HttpHeaders decoded = decoder.decode(bytes, 0, bytes.length);

                            try {
                                assertEquals(blocks == 0 ? "v".repeat(40000) : null, decoded.getString("x-large"));
                                assertEquals(blocks == 0 ? null : "yes", decoded.getString("x-end"));
                            } finally {
                                decoded.release();
                            }
                            blocks++;
                            block.reset();
                        }
                        ended |= Http2Flags.endStream(frame.flags());
                    } else if (frame.type() == Http2FrameType.DATA) {
                        assertEquals(1, blocks);
                        assertFalse(Http2Flags.endStream(frame.flags()));
                        content.write(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                    } else if (frame.type() == Http2FrameType.PING) {
                        assertEquals(Http2Flags.ACK, frame.flags());
                        ping++;
                    } else {
                        assertTrue(frame.type() == Http2FrameType.SETTINGS || frame.type() == Http2FrameType.PREFACE);
                    }
                }

                assertEquals(2, blocks);
                assertEquals(1, ping);
                assertTrue(ended);
                assertEquals("b".repeat(40000), content.toString(StandardCharsets.US_ASCII));
                assertTrue(body.isFree());
                assertTrue(h.src.hasSlot());
            }
        });
    }

    @Test
    public void productionPipelineAutomaticallyResumesOneSlotOutput() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ProtoConfig bounded = new ProtoConfig();
                bounded.setSndSlotSize(1);
                ctx.addLastEncoder("bounded", bounded, (context, src, dst) -> {
                    while (src.hasMore() && dst.hasSlot()) {
                        dst.offerMessage(src.takeMessage());
                    }
                    return ProtoStatus.Next;
                });
                ctx.addLast("encoder", new Http2ObjectDuplex(this.server));
            }, this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            if (this.server) {
                prepareHttp2ResponseEncoder(pipe, 1);
            }
            ByteBuf body = ascii("b".repeat(40000));
            HttpObject message = message(body, true);
            ((HttpHeaders) message).addHeader("x-large", "v".repeat(40000));
            List<Http2Frame> frames = sendAndOutBound(pipe, message);
            try {
                assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                assertTrue(body.isFree());
                assertEquals(40000, frames.stream().filter(frame -> frame.type() == Http2FrameType.DATA).mapToInt(Http2Frame::payloadLength).sum());
                assertTrue(frames.stream().anyMatch(frame -> frame.type() == Http2FrameType.CONTINUATION));
                Http2Frame last = frames.get(frames.size() - 1);
                assertEquals(Http2FrameType.HEADERS, last.type());
                assertTrue(Http2Flags.endStream(last.flags()));
            } finally {
                free(frames);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void streamErrorDuringHeaderBackpressureWaitsForEndHeaders() throws Throwable {
        autoCloseNeta(neta -> {
            AtomicBoolean paused = new AtomicBoolean();
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> {
                ProtoConfig bounded = new ProtoConfig();
                bounded.setSndSlotSize(1);
                ProtoHandler<Http2Frame, Http2Frame> gate = (context, src, dst) -> {
                    while (!paused.get() && src.hasMore() && dst.hasSlot()) {
                        Http2Frame frame = src.takeMessage();
                        dst.offerMessage(frame);
                        if (frame.type() == Http2FrameType.HEADERS && !Http2Flags.endHeaders(frame.flags())) {
                            paused.set(true);
                        }
                    }
                    return ProtoStatus.Next;
                };
                ctx.addLastEncoder("gate", bounded, gate);
                ctx.addLast("h2", new Http2ObjectDuplex(this.server));
            }, this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            if (this.server) {
                HttpHeaders fields = headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/");
                try {
                    free(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, encodeHeaders(fields))));
                    free(receiveAndOutBound(pipe));
                } finally {
                    fields.release();
                }
            }
            ByteBuf body = ascii("pending body");
            HttpObject message = message(body, false);
            ((HttpHeaders) message).addHeader("x-large", "v".repeat(60000));
            List<Http2Frame> initial = sendAndOutBound(pipe, message);
            try {
                assertTrue(paused.get());
                assertFalse(body.isFree());
                List<Http2Frame> blocked = receiveAndOutBound(pipe, Http2Frame.windowUpdate(1, ByteBuffer.allocate(4).putInt(Integer.MAX_VALUE).array()));
                try {
                    assertTrue(blocked.isEmpty(), "RST_STREAM cannot interrupt an unfinished header block");
                    assertTrue(body.isFree());
                    assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
                } finally {
                    free(blocked);
                }
                paused.set(false);
                pipe.channel().flush();
                assertTrue(waitUntil(() -> !pipe.channelOutbound().isEmpty(), 1000));
                List<Http2Frame> remaining = receiveAndOutBound(pipe);
                try {
                    boolean endHeaders = false;
                    boolean reset = false;

                    for (Http2Frame frame : remaining) {
                        if (!endHeaders) {
                            assertEquals(Http2FrameType.CONTINUATION, frame.type());
                            endHeaders = Http2Flags.endHeaders(frame.flags());
                        } else {
                            assertEquals(Http2FrameType.RST_STREAM, frame.type());
                            assertFalse(reset);
                            reset = true;
                        }
                    }

                    assertTrue(endHeaders);
                    assertTrue(reset);
                    assertFalse(pipe.channel().isClose());
                } finally {
                    free(remaining);
                }
            } finally {
                free(initial);
                pipe.channel().closeNow();
            }
        });
    }

    private HttpObject message(ByteBuf body, boolean trailers) {
        HttpObject message;
        if (this.server) {
            FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, body);
            if (trailers) {
                response.trailingHeaders().addHeader("x-end", "yes");
            }
            message = response;
        } else {
            FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/", body);
            request.scheme("https");
            if (trailers) {
                request.trailingHeaders().addHeader("x-end", "yes");
            }
            message = request;
        }
        message.streamId(1);
        return message;
    }

    private class Harness implements AutoCloseable {
        private final Http2ObjectEncoder     encoder = new Http2ObjectEncoder(server) {
            @Override
            public void onInit(String name, int poolSize, ProtoContext context) {
                super.onInit(name, poolSize, context);
                Harness.this.context = context;
            }
        };
        private final ProtoQueue<HttpObject> src     = new ProtoQueue<>(1);
        private final ProtoQueue<Http2Frame> dst     = new ProtoQueue<>(1);
        private final VirtualPipe            pipe;
        private       ProtoContext           context;

        private Harness(NetManager neta) throws Throwable {
            this.pipe = openVirtualPipe(neta, ctx -> ctx.addLast("encoder", new Http2ObjectDecoder(server), this.encoder), server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            assertNotNull(this.context);
            if (server) {
                prepareHttp2ResponseEncoder(this.pipe, 1);
            }
        }

        private void run() throws Throwable {
            assertEquals(ProtoStatus.Next, this.encoder.onMessage(this.context, this.src, this.dst));
        }

        private Http2EncoderContent state() {
            return this.context.context(Http2EncoderContent.class);
        }

        private Http2DecoderContent connection() {
            return this.context.context(Http2DecoderContent.class);
        }

        @Override
        public void close() {
            this.pipe.channel().closeNow();
            this.src.clearAndRelease();
            this.dst.clearAndRelease();
        }
    }
}
