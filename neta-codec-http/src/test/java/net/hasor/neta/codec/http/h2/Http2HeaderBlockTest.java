/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.BasicByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.LastHttpContent;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2HeaderBlockTest extends AbstractHttp2Test {
    private static final String VALUE = "abcdefghijklmnopqrstuvwxyz".repeat(64);

    @Test
    public void largeRequestSurvivesTinyInitialFragment() throws Throwable {
        verifyHeaders(true);
    }

    @Test
    public void largeResponseSurvivesTinyInitialFragment() throws Throwable {
        verifyHeaders(false);
    }

    private void verifyHeaders(boolean server) throws Throwable {
        for (int slots : new int[] { 1, 16 }) {
            autoCloseNeta(neta -> {
                ProtoConfig config = new ProtoConfig();
                config.setRcvSlotSize(slots);
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", config, new Http2ObjectDuplex(server)), server ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
                if (!server) {
                    prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                }
                HttpHeaders fields = server ? requestFields() : headers(":status", "200", "x-probe", VALUE, "x-tail", "end");
                byte[] bytes;
                try {
                    bytes = encodeHeaders(fields);
                } finally {
                    fields.release();
                }

                assertTrue(bytes.length > 512);
                assertTrue(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_STREAM, Arrays.copyOf(bytes, 1))).isEmpty());
                List<HttpObject> messages = receiveAndIntBound(pipe, Http2Frame.continuation(1, Http2Flags.END_HEADERS, Arrays.copyOfRange(bytes, 1, bytes.length)));
                try {
                    assertEquals(3, messages.size());
                    HttpHeaders decoded = (HttpHeaders) messages.get(1);
                    assertEquals(VALUE, decoded.getString("x-probe"));
                    assertEquals("end", decoded.getString("x-tail"));
                    assertInstanceOf(LastHttpContent.class, messages.get(2));
                } finally {
                    messages.forEach(HttpObject::release);
                }
            });
        }
    }

    @Test
    public void largePushPromiseSurvivesTinyInitialFragment() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(false)), VrtSoConfig.asClient());
            prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
            HttpHeaders fields = requestFields();
            List<Http2Frame> frames;
            try {
                frames = pushPromiseFrames(1, 2, fields, 4096, 16);
            } finally {
                fields.release();
            }
            assertTrue(receiveAndIntBound(pipe, frames.toArray()).isEmpty());
            Http2PushPromiseEvent event = findEvent(pipe.channelEvents(), Http2PushPromiseEvent.class);
            assertNotNull(event);
            assertEquals(VALUE, event.headers().getString("x-probe"));
            assertEquals("end", event.headers().getString("x-tail"));
        });
    }

    private static HttpHeaders requestFields() {
        return headers(":method", "GET", ":scheme", "http", ":authority", "example.test", ":path", "/", "x-probe", VALUE, "x-tail", "end");
    }

    @Test
    public void huffmanExpansionDoesNotConfuseCompressedAndDecodedLimits() throws Throwable {
        String value = "\u00ff".repeat(200);
        byte[] encoded = HpackHuffman.encode(value);
        assertTrue(encoded.length > 512);
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        // Static GET, http, /, followed by literal :authority and x-probe fields.
        wire.writeBytes(new byte[] { (byte) 0x82, (byte) 0x86, (byte) 0x84, 1, 1, 'a', 0, 7, 'x', '-', 'p', 'r', 'o', 'b', 'e', (byte) 0xff });
        int remaining = encoded.length - 127;
        while (remaining >= 128) {
            wire.write((remaining & 127) | 128);
            remaining >>>= 7;
        }
        wire.write(remaining);
        wire.writeBytes(encoded);
        byte[] bytes = wire.toByteArray();
        autoCloseNeta(neta -> {
            Http2Settings settings = Http2Settings.defaultLocalSettings(true).maxHeaderListSize(512);
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(true, settings)), VrtSoConfig.asServer());
            assertTrue(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_STREAM, Arrays.copyOf(bytes, 1))).isEmpty());
            List<HttpObject> messages = receiveAndIntBound(pipe, Http2Frame.continuation(1, Http2Flags.END_HEADERS, Arrays.copyOfRange(bytes, 1, bytes.length)));
            try {
                assertEquals(3, messages.size());
                assertEquals(value, ((HttpHeaders) messages.get(1)).getString("x-probe"));
            } finally {
                messages.forEach(HttpObject::release);
            }
        });
    }

    @Test
    public void largestAdvertisedLimitGrowsLazilyWithoutOverflow() throws Throwable {
        autoCloseNeta(neta -> {
            Http2Settings settings = Http2Settings.defaultLocalSettings(true).maxHeaderListSize(0xffffffffL);
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(true, settings)), VrtSoConfig.asServer());
            HttpHeaders fields = requestFields();
            byte[] bytes;
            try {
                bytes = encodeHeaders(fields);
            } finally {
                fields.release();
            }
            assertTrue(receiveAndIntBound(pipe, Http2Frame.headers(1, Http2Flags.END_STREAM, Arrays.copyOf(bytes, 1))).isEmpty());
            Http2DecoderContent state = pipe.channel().findProtoContext(Http2DecoderContent.class);
            ByteBuf block = state.openHeaderBlock();
            assertNotNull(block);
            assertTrue(block.capacity() <= 4096, "initial allocation must remain small");
            List<HttpObject> messages = receiveAndIntBound(pipe, Http2Frame.continuation(1, Http2Flags.END_HEADERS, Arrays.copyOfRange(bytes, 1, bytes.length)));
            try {
                assertEquals(3, messages.size());
                assertEquals(VALUE, ((HttpHeaders) messages.get(1)).getString("x-probe"));
                assertFalse(state.hasOpenHeaderBlock());
                assertEquals(0, block.refCnt());
            } finally {
                messages.forEach(HttpObject::release);
            }
        });
    }

    @Test
    public void unfinishedHeadersCannotAccumulateWithoutLimit() throws Throwable {
        verifyAccumulationLimit(false);
    }

    @Test
    public void unfinishedPushPromiseCannotAccumulateWithoutLimit() throws Throwable {
        verifyAccumulationLimit(true);
    }

    private void verifyAccumulationLimit(boolean push) throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(!push)), push ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
            if (push) {
                prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
            }
            Http2Frame initial = push ? Http2Frame.pushPromise(1, 0, new byte[] { 0, 0, 0, 2 }) : Http2Frame.headers(1, 0, new byte[0]);
            assertTrue(receiveAndIntBound(pipe, initial).isEmpty());
            Http2DecoderContent state = pipe.channel().findProtoContext(Http2DecoderContent.class);
            ByteBuf pending = state.openHeaderBlock();
            assertNotNull(pending);
            for (int i = 0; i < 3; i++) {
                assertTrue(receiveAndIntBound(pipe, Http2Frame.continuation(1, 0, new byte[16384])).isEmpty());
            }

            assertGoAway(pipe, 0, Http2ErrorCode.ENHANCE_YOUR_CALM, "compressed field block");
            assertFalse(state.hasOpenHeaderBlock());
            assertEquals(0, pending.refCnt());
        });
    }

    @Test
    public void receiveFailureImmediatelyReleasesOpenHeaderBlock() {
        Http2DecoderContent state = new Http2DecoderContent(true, Http2Settings.defaultLocalSettings(true));
        ByteBuf pending = ByteBuf.wrap(new byte[] { 1, 2 });
        state.openHeaderBlockOn(1, Http2FrameType.HEADERS, -1, pending, false, -1);
        try {
            state.failReceiving();
            assertFalse(state.hasOpenHeaderBlock());
            assertEquals(0, pending.refCnt());
        } finally {
            state.releaseAll();
        }
    }

    @Test
    public void oversizedInitialBlockCannotBypassLimit() throws Throwable {
        for (boolean push : new boolean[] { false, true }) {
            for (int flags : new int[] { 0, Http2Flags.END_HEADERS }) {
                autoCloseNeta(neta -> {
                    Http2Settings settings = Http2Settings.defaultLocalSettings(!push).maxHeaderListSize(64);
                    VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(!push, settings)), push ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
                    if (push) {
                        prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                    }
                    byte[] bytes = new byte[512];
                    Http2Frame frame;
                    if (push) {
                        bytes[3] = 2;
                        frame = Http2Frame.pushPromise(1, flags, bytes);
                    } else {
                        frame = Http2Frame.headers(1, flags, bytes);
                    }

                    assertTrue(receiveAndIntBound(pipe, frame).isEmpty());
                    assertGoAway(pipe, 0, Http2ErrorCode.ENHANCE_YOUR_CALM, "compressed field block");
                });
            }
        }
    }

    @Test
    public void exactCompressedLimitIsAllowedButNextByteCloses() throws Throwable {
        for (boolean push : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                Http2Settings settings = Http2Settings.defaultLocalSettings(!push).maxHeaderListSize(64);
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(!push, settings)), push ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
                if (push) {
                    prepareHttp2ResponseDecoder(pipe, 1, HttpMethod.GET, "/");
                }
                assertTrue(receiveAndIntBound(pipe, push ? Http2Frame.pushPromise(1, 0, new byte[] { 0, 0, 0, 2 }) : Http2Frame.headers(1, 0, new byte[0])).isEmpty());
                Http2DecoderContent state = pipe.channel().findProtoContext(Http2DecoderContent.class);
                ByteBuf block = state.openHeaderBlock();
                assertTrue(receiveAndIntBound(pipe, Http2Frame.continuation(1, 0, new byte[288])).isEmpty());
                assertFalse(pipe.channel().isClose());
                assertEquals(288, block.writerIndex());
                assertTrue(receiveAndIntBound(pipe, Http2Frame.continuation(1, 0, new byte[1])).isEmpty());
                assertGoAway(pipe, 0, Http2ErrorCode.ENHANCE_YOUR_CALM, "compressed field block");
                assertFalse(state.hasOpenHeaderBlock());
                assertEquals(0, block.refCnt());
            });
        }
    }

    @Test
    public void malformedCompletedBlockReleasesStorageBeforeConnectionError() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(true)), VrtSoConfig.asServer());
            assertTrue(receiveAndIntBound(pipe, Http2Frame.headers(1, 0, new byte[] { (byte) 0x80 })).isEmpty());
            Http2DecoderContent state = pipe.channel().findProtoContext(Http2DecoderContent.class);
            ByteBuf block = state.openHeaderBlock();
            assertTrue(receiveAndIntBound(pipe, Http2Frame.continuation(1, Http2Flags.END_HEADERS, new byte[0])).isEmpty());
            assertGoAway(pipe, 0, Http2ErrorCode.COMPRESSION_ERROR, "index");
            assertFalse(state.hasOpenHeaderBlock());
            assertEquals(0, block.refCnt());
        });
    }

    @Test
    public void closeAndWrongContinuationEnvelopeReleaseAccumulation() throws Throwable {
        for (boolean malformed : new boolean[] { false, true }) {
            autoCloseNeta(neta -> {
                VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(true)), VrtSoConfig.asServer());
                assertTrue(receiveAndIntBound(pipe, Http2Frame.headers(1, 0, new byte[] { (byte) 0x82 })).isEmpty());
                Http2DecoderContent state = pipe.channel().findProtoContext(Http2DecoderContent.class);
                ByteBuf block = state.openHeaderBlock();
                assertNotNull(block);
                if (malformed) {
                    assertTrue(receiveAndIntBound(pipe, Http2Frame.continuation(3, 0, new byte[0])).isEmpty());
                    assertGoAway(pipe, 0, Http2ErrorCode.PROTOCOL_ERROR, "CONTINUATION");
                }
                pipe.channel().close().get(5, TimeUnit.SECONDS);

                assertFalse(state.hasOpenHeaderBlock());
                assertEquals(0, block.refCnt());
            });
        }
    }

    @Test
    public void shortWriteCannotLeaveReusablePartialState() throws Throwable {
        verifyBufferFailure(0);
        verifyBufferFailure(1);
    }

    @Test
    public void failedInitialAllocationCannotLeaveReusablePartialState() throws Throwable {
        verifyBufferFailure(2);
        verifyBufferFailure(4);
    }

    @Test
    public void failedGrowthCannotLeaveReusablePartialState() throws Throwable {
        verifyBufferFailure(3);
        verifyBufferFailure(5);
    }

    @Test
    public void failedCompletedBlockReadCannotLeaveReusablePartialState() throws Throwable {
        verifyBufferFailure(6);
        verifyBufferFailure(7);
        verifyBufferFailure(8);
    }

    private void verifyBufferFailure(int mode) throws Throwable {
        HeaderBlockAllocator allocator = new HeaderBlockAllocator(mode);
        NetConfig config = new NetConfig();
        config.setBufAllocator(allocator);
        NetManager neta = new NetManager(config);
        try {
            VirtualPipe pipe = openVirtualPipe(neta, ctx -> ctx.addLast("message", new Http2ObjectDuplex(true)), VrtSoConfig.asServer());
            Http2DecoderContent state = pipe.channel().findProtoContext(Http2DecoderContent.class);
            allocator.armed = true;
            assertTrue(receiveAndIntBound(pipe, Http2Frame.headers(1, 0, new byte[] { (byte) 0x82 })).isEmpty());
            ByteBuf pending = state.openHeaderBlock();
            if (mode == 1 || mode == 3 || mode == 5) {
                assertNotNull(pending);
                assertTrue(receiveAndIntBound(pipe, Http2Frame.continuation(1, 0, new byte[16384])).isEmpty());
            } else if (mode >= 6) {
                assertNotNull(pending);
                assertTrue(receiveAndIntBound(pipe, Http2Frame.continuation(1, Http2Flags.END_HEADERS, new byte[0])).isEmpty());
            }
            assertTrue(pipe.channel().isClose(), "failure mode " + mode + " must close automatically");
            pipe.channel().close().get(5, TimeUnit.SECONDS);
            assertFalse(state.hasOpenHeaderBlock());
            if (pending != null) {
                assertEquals(0, pending.refCnt());
            }
            if (mode < 2) {
                assertGoAway(pipe, 0, Http2ErrorCode.INTERNAL_ERROR, "incomplete compressed field block write");
            } else if (mode == 6) {
                assertTrue(allocator.failed);
                assertGoAway(pipe, 0, Http2ErrorCode.INTERNAL_ERROR, "incomplete compressed field block read");
            } else {
                assertTrue(allocator.failed, "the allocator must actually inject the failure");
                assertTrue(pipe.channelInboundErrors().stream().anyMatch(error -> error.getMessage().contains("injected header")), "original allocation failure must remain observable");
            }
            assertEquals(0, allocator.metric().totalActiveAllocations());
        } finally {
            allocator.armed = false;
            neta.shutdown();
        }
    }

    private static final class HeaderBlockAllocator extends BasicByteBufAllocator {
        private final int     mode;
        private       boolean armed;
        private       boolean failed;

        private HeaderBlockAllocator(int mode) {
            super(false, 256, 256);
            this.mode = mode;
        }

        @Override
        public ByteBuf buffer(int initial, int maximum) {
            if (this.armed) {
                if (this.mode < 2) {
                    return super.buffer(this.mode, this.mode);
                }
                if (this.mode == 2) {
                    this.failed = true;
                    throw new IllegalStateException("injected header allocation failure");
                }
                if (this.mode == 4) {
                    this.failed = true;
                    throw new OutOfMemoryError("injected header allocation failure");
                }

                return new ByteBufProxy(super.buffer(initial, maximum)) {
                    @Override
                    public int writeBytes(byte[] src, int off, int len) {
                        if ((long) writerIndex() + len > capacity()) {
                            HeaderBlockAllocator.this.failed = true;
                            if (HeaderBlockAllocator.this.mode == 5) {
                                throw new OutOfMemoryError("injected header growth failure");
                            }

                            throw new IllegalStateException("injected header growth failure");
                        }
                        return super.writeBytes(src, off, len);
                    }

                    @Override
                    public int getBytes(int offset, byte[] dst, int dstOffset, int dstLen) {
                        if (HeaderBlockAllocator.this.mode >= 6) {
                            HeaderBlockAllocator.this.failed = true;
                            if (HeaderBlockAllocator.this.mode == 6) {
                                return dstLen - 1;
                            }
                            if (HeaderBlockAllocator.this.mode == 7) {
                                throw new IllegalStateException("injected header read failure");
                            }

                            throw new OutOfMemoryError("injected header read failure");
                        }
                        return super.getBytes(offset, dst, dstOffset, dstLen);
                    }
                };
            }
            return super.buffer(initial, maximum);
        }

        @Override
        public boolean isDirect() {
            return false;
        }

        @Override
        public ByteBuffer jvmBuffer(int capacity) {
            return ByteBuffer.allocate(capacity);
        }
    }
}
