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
public class Http2HeadersFrameValidationTest extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean server : new boolean[] { false, true }) {
            for (int slots : new int[] { 1, 16 }) {
                for (int offset : new int[] { 0, 7 }) {
                    result.add(new Object[] { server, slots, offset });
                }
            }
        }

        return result;
    }

    private final boolean server;
    private final int     slots;
    private final int     offset;

    public Http2HeadersFrameValidationTest(boolean server, int slots, int offset) {
        this.server = server;
        this.slots = slots;
        this.offset = offset;
    }

    @Test
    public void shortMandatoryFieldsAreConnectionFrameSizeErrors() throws Throwable {
        autoCloseNeta(neta -> {
            for (int flags : new int[] { 8, 32, 40 }) {
                int prefix = (flags == 8 ? 1 : flags == 32 ? 5 : 6);
                for (int length = 0; length < prefix; length++) {
                    for (int end : new int[] { 0, Http2Flags.END_HEADERS }) {
                        this.reject(neta, flags | end, new byte[length], Http2ErrorCode.FRAME_SIZE_ERROR);
                    }
                }
            }
        });
    }

    @Test
    public void paddingCannotConsumePriorityBytesOrExceedPayload() throws Throwable {
        autoCloseNeta(neta -> {
            for (int flags : new int[] { 8, 40 }) {
                for (int padding : new int[] { 1, 5, 255 }) {
                    byte[] payload = new byte[flags == 8 ? 1 : 6];
                    payload[0] = (byte) padding;
                    this.reject(neta, flags | Http2Flags.END_HEADERS, payload, Http2ErrorCode.PROTOCOL_ERROR);
                }
            }
        });
    }

    @Test
    public void optionalFieldsStayOutOfFragmentedAndFollowingHeaderBlocks() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = this.open(neta);
            HttpHeaders fields = this.server ? headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/") : headers(":status", "200");
            fields.setHeader("x-probe", "shared-dictionary-value");
            fields.setHeader("x-tail", "retained-tail");
            try {
                HpackEncoder encoder = new HpackEncoder(4096);
                int stream = 1;
                int firstLength = 0;

                for (int flags : new int[] { 0, 8, 32, 40 }) {
                    boolean padded = (flags & 8) != 0;
                    boolean priority = (flags & 32) != 0;

                    for (int padding : padded ? new int[] { 0, 1, 255 } : new int[] { 0 }) {
                        for (int fragment : new int[] { 0, 1, -1 }) {
                            if (!this.server) {
                                prepareHttp2ResponseDecoder(pipe, stream, HttpMethod.GET, "/");
                            }
                            byte[] block = encoder.encode(fields);
                            if (stream == 1) {
                                firstLength = block.length;
                            } else {
                                assertTrue(block.length < firstLength, "following block must use shared HPACK state");
                            }
                            int first = fragment < 0 ? block.length : fragment;
                            ByteBuffer payload = ByteBuffer.allocate((padded ? 1 : 0) + (priority ? 5 : 0) + first + padding);
                            if (padded) {
                                payload.put((byte) padding);
                            }
                            if (priority) {
                                payload.putInt(fragment == 0 ? 0 : 0x80000000).put((byte) (fragment == 0 ? 0 : 255));
                            }
                            payload.put(block, 0, first);
                            int headerFlags = flags | Http2Flags.END_STREAM | 0x80 | (fragment < 0 ? Http2Flags.END_HEADERS : 0);
                            List<HttpObject> decoded = receiveAndIntBound(pipe, this.frame(stream, headerFlags, payload.array()));
                            if (fragment >= 0) {
                                try {
                                    assertTrue(decoded.isEmpty(), "incomplete field block must not publish a message");
                                } finally {
                                    free(decoded);
                                }
                                decoded = receiveAndIntBound(pipe, new Http2Frame(Http2FrameType.CONTINUATION, 0xff, stream, Arrays.copyOfRange(block, first, block.length)));
                            }
                            try {
                                assertEquals(1, decoded.size());
                                HttpObject message = decoded.get(0);
                                assertFalse(message.isBad(), message.badReason());
                                assertEquals(stream, message.streamId());
                                assertTrue(this.server ? message instanceof FullHttpRequest : message instanceof FullHttpResponse);
                                assertEquals("shared-dictionary-value", ((HttpHeaders) message).getString("x-probe"));
                                assertEquals("retained-tail", ((HttpHeaders) message).getString("x-tail"));
                                assertEquals(0, ((HttpContent) message).content().readableBytes());
                            } finally {
                                free(decoded);
                            }
                            if (this.server) {
                                DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
                                response.streamId(stream);
                                free(sendAndOutBound(pipe, response));
                            }
                            stream += 2;
                        }
                    }
                }

                assertTrue(pipe.channelInboundErrors().isEmpty(), pipe.channelInboundErrors().toString());
                assertNull(findEvent(pipe.channelEvents(), Http2GoawayEvent.class));
                assertNull(findEvent(pipe.channelEvents(), Http2ResetEvent.class));
                assertFalse(pipe.channel().isClose());
            } finally {
                fields.release();
                this.close(pipe);
            }
        });
    }

    @Test
    public void interruptedHeaderBlockRejectsEvenOtherwiseIgnorableFrames() throws Throwable {
        autoCloseNeta(neta -> {
            for (Http2Frame interrupt : new Http2Frame[] { new Http2Frame(Http2FrameType.DATA, 0, 1, new byte[0]), new Http2Frame(Http2FrameType.HEADERS, 5, 3, new byte[0]), new Http2Frame(Http2FrameType.RST_STREAM, 0, 1, new byte[4]), new Http2Frame(Http2FrameType.SETTINGS, 0, 0, new byte[0]), new Http2Frame(Http2FrameType.PING, 0, 0, new byte[8]), new Http2Frame(Http2FrameType.WINDOW_UPDATE, 0, 1, new byte[] { 0, 0, 0, 1 }), new Http2Frame(Http2FrameType.CONTINUATION, 4, 3, new byte[0]), new Http2Frame(240, 0xff, 1, new byte[0]) }) {
                VirtualPipe pipe = this.open(neta);
                try {
                    if (!this.server) {
                        prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                    }
                    assertTrue(receiveAndIntBound(pipe, this.frame(1, Http2Flags.END_STREAM, new byte[0])).isEmpty());
                    List<HttpObject> objects = receiveAndIntBound(pipe, interrupt);
                    try {
                        assertTrue(objects.isEmpty());
                        assertGoAway(pipe, 0, Http2ErrorCode.PROTOCOL_ERROR, "CONTINUATION");
                    } finally {
                        free(objects);
                    }
                } finally {
                    this.close(pipe);
                }
            }
        });
    }

    @Test
    public void continuationRequiresAnUnfinishedBlock() throws Throwable {
        autoCloseNeta(neta -> {
            for (boolean completedBlock : new boolean[] { false, true }) {
                VirtualPipe pipe = this.open(neta);
                try {
                    if (completedBlock) {
                        if (!this.server) {
                            prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                        }
                        HttpHeaders fields = this.server ? headers(":method", "GET", ":scheme", "https", ":authority", "example.test", ":path", "/") : headers(":status", "200");
                        try {
                            List<HttpObject> initial = receiveAndIntBound(pipe, this.frame(1, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, encodeHeaders(fields)));
                            try {
                                assertEquals(1, initial.size());
                                assertFalse(initial.get(0).isBad());
                            } finally {
                                free(initial);
                            }
                        } finally {
                            fields.release();
                        }
                    }

                    List<HttpObject> received = receiveAndIntBound(pipe, Http2Frame.continuation(1, Http2Flags.END_HEADERS, new byte[0]));
                    try {
                        assertTrue(received.isEmpty());
                        assertGoAway(pipe, this.server && completedBlock ? 1 : 0, Http2ErrorCode.PROTOCOL_ERROR, "CONTINUATION");
                    } finally {
                        free(received);
                    }
                } finally {
                    this.close(pipe);
                }
            }
        });
    }

    private VirtualPipe open(NetManager neta) throws Throwable {
        ProtoConfig config = new ProtoConfig();
        config.setRcvSlotSize(this.slots);
        config.setSndSlotSize(this.slots);
        return openVirtualPipe(neta, ctx -> {
            ctx.addLast("http", config, new Http2ObjectDuplex(this.server));
            if (this.server) {
                ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
            } else {
                ctx.addLastDecoder("aggregate", new HttpResponseAggregator());
            }
        }, this.server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
    }

    private Http2Frame frame(int stream, int flags, byte[] payload) {
        byte[] guarded = new byte[this.offset + payload.length + 7];
        Arrays.fill(guarded, (byte) 0xff);
        System.arraycopy(payload, 0, guarded, this.offset, payload.length);
        return new Http2Frame(Http2FrameType.HEADERS, flags, stream, guarded, this.offset, payload.length);
    }

    private void reject(NetManager neta, int flags, byte[] payload, long error) throws Throwable {
        VirtualPipe pipe = this.open(neta);
        try {
            if (!this.server) {
                prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
            }
            List<HttpObject> decoded = receiveAndIntBound(pipe, this.frame(1, flags, payload));
            try {
                assertTrue(decoded.isEmpty());
                assertGoAway(pipe, 0, error, null);
            } finally {
                free(decoded);
            }
            pipe.channel().close().get(5, TimeUnit.SECONDS);
        } finally {
            this.close(pipe);
        }
    }

    private void close(VirtualPipe pipe) {
        pipe.channel().closeNow();
        free(drainQueue(pipe.channelInbound()));
        free(drainQueue(pipe.channelOutbound()));
    }
}
