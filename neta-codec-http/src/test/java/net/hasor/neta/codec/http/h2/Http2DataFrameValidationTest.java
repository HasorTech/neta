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
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0},slots={1},offset={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2DataFrameValidationTest extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean server : new boolean[] { false, true }) {
            for (int slots : new int[] { 1, 16 }) {
                for (int offset : new int[] { 0, 7 })
                    result.add(new Object[] { server, slots, offset });
            }
        }

        return result;
    }

    private final boolean server;
    private final int     slots;
    private final int     offset;

    public Http2DataFrameValidationTest(boolean server, int slots, int offset) {
        this.server = server;
        this.slots = slots;
        this.offset = offset;
    }

    @Test
    public void malformedPaddingPrecedesWindowAndStreamStateErrors() throws Throwable {
        autoCloseNeta(neta -> {
            for (int phase = 0; phase < 3; phase++) {
                for (int length : new int[] { 0, 1, 2, 255 }) {
                    for (boolean end : new boolean[] { false, true }) {
                        VirtualPipe pipe = this.open(neta, 0);
                        try {
                            int stream = phase == 2 ? 5 : 1;
                            if (phase == 1) {
                                free(receiveAndIntBound(pipe, Http2Frame.rstStream(1, ByteBuffer.allocate(4).putInt(8).array())));
                                pipe.channelEvents().clear();
                            }
                            byte[] payload = new byte[length];
                            if (length > 0) {
                                payload[0] = (byte) length;
                            }
                            List<HttpObject> received = receiveAndIntBound(pipe, this.data(stream, 0xfe | (end ? 1 : 0), payload));
                            try {
                                assertTrue(received.isEmpty(), "malformed DATA must not publish content");
                                assertGoAway(pipe, this.server ? 3 : 0, length == 0 ? Http2ErrorCode.FRAME_SIZE_ERROR : Http2ErrorCode.PROTOCOL_ERROR, null);
                            } finally {
                                free(received);
                            }
                            pipe.channel().close().get(5, TimeUnit.SECONDS);
                        } finally {
                            this.close(pipe);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void paddingIsCreditedWithoutReleasingTheApplicationByte() throws Throwable {
        autoCloseNeta(neta -> {
            for (int padding : new int[] { 0, 1, 255 }) {
                VirtualPipe pipe = this.open(neta, padding + 2);
                List<HttpObject> received = new ArrayList<>();

                try {
                    byte[] payload = new byte[padding + 2];
                    payload[0] = (byte) padding;
                    payload[1] = 'x';
                    received = receiveAndIntBound(pipe, this.data(1, 0xfe, payload));
                    assertEquals(1, received.size());
                    HttpContent content = (HttpContent) received.get(0);
                    assertFalse(content.isBad());
                    assertFalse(content instanceof LastHttpContent);
                    assertEquals(1, content.content().readableBytes());
                    assertEquals('x', content.content().getByte(0));
                    ByteBuf held = content.content();
                    List<Http2Frame> sent = this.flushed(pipe);

                    try {
                        assertEquals(padding + 1, credit(sent, 1));
                        assertEquals(0, credit(sent, 3));
                        assertEquals(0, credit(sent, 0));
                    } finally {
                        free(sent);
                    }
                    assertEquals(1, held.refCnt());
                    free(received);
                    received.clear();

                    assertEquals(0, held.refCnt());
                    this.assertEmptyEnd(pipe, 1);
                    this.assertEmptyEnd(pipe, 3);
                    this.healthy(pipe);
                } finally {
                    free(received);
                    this.close(pipe);
                }
            }
        });
    }

    @Test
    public void emptyTerminalDataIsLegalAtZeroWindowButPadLengthConsumesCredit() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = this.open(neta, 0);
            try {
                this.assertEmptyEnd(pipe, 1);
                this.assertEmptyEnd(pipe, 3);
                this.healthy(pipe);
            } finally {
                this.close(pipe);
            }
            pipe = this.open(neta, 0);
            try {
                free(receiveAndIntBound(pipe, this.data(1, 0xff, new byte[] { 0 })));
                List<Http2Frame> frames = this.flushed(pipe);
                try {
                    Http2Frame reset = findFrame(frames, Http2FrameType.RST_STREAM);
                    assertNotNull(reset);
                    assertEquals(1, reset.streamId());
                    assertEquals(Http2ErrorCode.FLOW_CONTROL_ERROR, readHttp2UnsignedInt(reset.payload(), reset.payloadOffset()));
                    assertEquals(0, credit(frames, 1));
                    assertNull(findFrame(frames, Http2FrameType.GOAWAY));
                } finally {
                    free(frames);
                }
                this.assertEmptyEnd(pipe, 3);
                this.healthy(pipe);
            } finally {
                this.close(pipe);
            }
        });
    }

    @Test
    public void dataCannotOpenAnIdleStream() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = this.open(neta, 65535);
            try {
                List<HttpObject> received = receiveAndIntBound(pipe, this.data(5, Http2Flags.END_STREAM, new byte[] { 'x' }));
                try {
                    assertTrue(received.isEmpty(), "idle DATA must not publish content");
                    assertGoAway(pipe, this.server ? 3 : 0, Http2ErrorCode.PROTOCOL_ERROR, null);
                } finally {
                    free(received);
                }
            } finally {
                this.close(pipe);
            }
        });
    }

    @Test
    public void latePaddedDataReturnsOnlyConnectionCreditAndPreservesSibling() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = this.open(neta, 65535);
            try {
                this.assertEmptyEnd(pipe, 1);
                Http2DecoderContent state = pipe.channel().findProtoContext(Http2DecoderContent.class);
                assertEquals(Http2StreamState.HALF_CLOSED_REMOTE, state.getStream(1).state());
                byte[] payload = new byte[16384];
                payload[0] = (byte) 255;
                for (int i = 0; i < 2; i++) {
                    List<HttpObject> objects = receiveAndIntBound(pipe, this.data(1, 0xfe, payload));
                    try {
                        assertTrue(objects.isEmpty(), "late DATA must not publish body bytes");
                    } finally {
                        free(objects);
                    }
                }
                List<Http2Frame> frames = this.flushed(pipe);
                try {
                    assertEquals(1, frames.stream().filter(f -> f.type() == Http2FrameType.RST_STREAM).count());
                    Http2Frame reset = findFrame(frames, Http2FrameType.RST_STREAM);
                    assertEquals(1, reset.streamId());
                    assertEquals(Http2ErrorCode.STREAM_CLOSED, readHttp2UnsignedInt(reset.payload(), reset.payloadOffset()));
                    assertEquals(32768, credit(frames, 0));
                    assertEquals(0, credit(frames, 1));
                    assertEquals(0, credit(frames, 3));
                    assertNull(findFrame(frames, Http2FrameType.GOAWAY));
                } finally {
                    free(frames);
                }
                List<HttpObject> sibling = receiveAndIntBound(pipe, this.data(3, 0xf7, new byte[] { 'o', 'k' }));
                try {
                    assertEquals(1, sibling.size());
                    assertInstanceOf(LastHttpContent.class, sibling.get(0));
                    assertFalse(sibling.get(0).isBad());
                    assertEquals("ok", utf8(((HttpContent) sibling.get(0)).content()));
                } finally {
                    free(sibling);
                }
                this.healthy(pipe);
            } finally {
                this.close(pipe);
            }
        });
    }

    private VirtualPipe open(NetManager neta, int window) throws Throwable {
        ProtoConfig config = new ProtoConfig();
        config.setRcvSlotSize(this.slots);
        config.setSndSlotSize(this.slots);
        VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("h2", config, new Http2ObjectDuplex(this.server, new Http2Settings().initialWindowSize(window))), this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
        try {
            free(receiveAndOutBound(pipe, Http2Frame.settings(0, new byte[0])));
            free(receiveAndOutBound(pipe, Http2Frame.settingsAck()));
            HpackEncoder encoder = new HpackEncoder(4096);
            for (int stream : new int[] { 1, 3 }) {
                if (!this.server) {
                    DefaultHttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/");
                    request.scheme("https");
                    request.streamId(stream);
                    DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                    fields.streamId(stream);
                    fields.setHeader("host", "example.test");
                    free(sendAndOutBound(pipe, request, fields));
                }
                HttpHeaders fields = this.server ? headers(":method", "POST", ":scheme", "https", ":authority", "example.test", ":path", "/") : headers(":status", "200");
                try {
                    free(receiveAndIntBound(pipe, Http2Frame.headers(stream, Http2Flags.END_HEADERS, encoder.encode(fields))));
                } finally {
                    fields.release();
                }
            }
            free(this.flushed(pipe));
            return pipe;
        } catch (Throwable failure) {
            this.close(pipe);
            throw failure;
        }
    }

    private Http2Frame data(int stream, int flags, byte[] payload) {
        byte[] guarded = new byte[this.offset + payload.length + 7];
        Arrays.fill(guarded, (byte) 0xff);
        System.arraycopy(payload, 0, guarded, this.offset, payload.length);
        return new Http2Frame(Http2FrameType.DATA, flags, stream, guarded, this.offset, payload.length);
    }

    private void assertEmptyEnd(VirtualPipe pipe, int stream) {
        List<HttpObject> objects = receiveAndIntBound(pipe, this.data(stream, 0xf7, new byte[0]));
        try {
            assertEquals(1, objects.size());
            assertInstanceOf(LastHttpContent.class, objects.get(0));
            assertFalse(objects.get(0).isBad(), objects.get(0).badReason());
            assertEquals(stream, objects.get(0).streamId());
            assertEquals(0, ((HttpContent) objects.get(0)).content().readableBytes());
        } finally {
            free(objects);
        }
    }

    private List<Http2Frame> flushed(VirtualPipe pipe) throws Exception {
        pipe.channel().flush().get(5, TimeUnit.SECONDS);
        return receiveAndOutBound(pipe);
    }

    private static int credit(List<Http2Frame> frames, long stream) {
        return frames.stream().filter(f -> f.type() == Http2FrameType.WINDOW_UPDATE && f.streamId() == stream).mapToInt(f -> ByteBuffer.wrap(f.payload()).getInt(f.payloadOffset()) & 0x7fffffff).sum();
    }

    private void healthy(VirtualPipe pipe) {
        assertFalse(pipe.channel().isClose());
        assertNull(findEvent(pipe.channelEvents(), Http2GoawayEvent.class));
        assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
        assertTrue(pipe.channelOutboundErrors().isEmpty(), pipe.channelOutboundErrors().toString());
    }

    private void close(VirtualPipe pipe) {
        pipe.channel().closeNow();
        free(drainQueue(pipe.channelInbound()));
        free(drainQueue(pipe.channelOutbound()));
    }
}
