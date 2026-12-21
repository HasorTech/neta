/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.base64;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.Arrays;
import java.util.Base64;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.BadFrameException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.*;

class Base64CodecTest {
    @ParameterizedTest
    @EnumSource(Base64Mode.class)
    void oneByteChunksAndLargeBlocksMatchJdk(Base64Mode mode) throws Throwable {
        Base64.Encoder reference = switch (mode) {
            case STANDARD -> Base64.getEncoder();
            case URL_SAFE -> Base64.getUrlEncoder();
            case MIME -> Base64.getMimeEncoder();
        };
        for (int n : new int[] { 0, 1, 2, 3, 56, 57, 58, 115, 6143, 6144, 6145, 65537 }) {
            byte[] plain = new byte[n];
            new Random(n).nextBytes(plain);
            byte[] encoded = reference.encode(plain);
            int stride = n < 200 ? 1 : 12301;
            assertArrayEquals(encoded, transform(new Base64Encoder(mode), plain, stride), "encode " + n);
            assertArrayEquals(plain, transform(new Base64Decoder(mode), encoded, stride), "decode " + n);
        }
    }

    @Test
    void emptyFlushKeepsTailAndOnlyLastChunkPads() {
        var encoder = new Base64Encoder();
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<ByteBuf>(1);
        for (String part : new String[] { "ABCD", "EFGH", "IJ" }) {
            src.offerMessage(buf(part));
            encoder.onMessage(null, src, dst);
            String expected = switch (part) {
                case "ABCD" -> "QUJD";
                case "EFGH" -> "REVG";
                default -> "R0hJ";
            };
            assertEquals(expected, take(dst));
            src.offerMessage(ByteBuf.EMPTY);
            encoder.onMessage(null, src, dst);
            assertEquals(ProtoStatus.Next, encoder.onMessage(null, src, dst));
            assertFalse(dst.hasMore());
        }
        src.offerMessage(ByteBuf.LAST);
        encoder.onMessage(null, src, dst);
        assertTrue(dst.peekMessage().isLast());
        assertEquals("Sg==", take(dst));
    }

    @Test
    void twoDistinctStreamsReuseADuplexWithOneSlot() {
        var duplex = new Base64Duplex();
        var input = new ProtoQueue<ByteBuf>(2);
        var plain = new ProtoQueue<ByteBuf>(1);
        var output = new ProtoQueue<ByteBuf>(1);
        input.offerMessage(ByteBuf.last(buf("YQ==")));
        input.offerMessage(ByteBuf.last(buf("YmM=")));

        for (String encoded : new String[] { "YQ==", "YmM=" }) {
            duplex.onMessage(null, true, input, plain, plain, output);
            assertTrue(plain.peekMessage().isLast());
            duplex.onMessage(null, false, input, plain, plain, output);
            assertTrue(output.peekMessage().isLast());
            assertEquals(encoded, take(output));
        }
        assertFalse(input.hasMore());
    }

    @Test
    void decoderCompletesUnpaddedTailOnEofAfterBackpressure() {
        var decoder = new Base64Decoder();
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<ByteBuf>(1);
        src.offerMessage(buf("YWJjZA"));
        decoder.onMessage(null, src, dst);
        var end = new SoInputCloseEvent();
        decoder.onEvent(null, SoEventObject.of(null, SoInputCloseEvent.class, end));
        decoder.onMessage(null, src, dst);
        assertFalse(end.defer().isDone());
        assertEquals("abc", take(dst));
        decoder.onMessage(null, src, dst);
        assertTrue(end.defer().isDone());
        assertEquals("d", take(dst));
    }

    @ParameterizedTest
    @ValueSource(strings = { "A", "==", "A===", "AA=", "AA=a", "AB==A", "abc==", "A!bc", "AA A", "ab-_" })
    void invalidAlphabetOrPaddingReleasesInput(String value) {
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<ByteBuf>(1);
        ByteBuf input = ByteBuf.last(buf(value));
        src.offerMessage(input);
        try {
            assertThrows(BadFrameException.class, () -> new Base64Decoder().onMessage(null, src, dst));
            assertEquals(0, input.refCnt());
        } finally {
            src.clearAndRelease();
            dst.clearAndRelease();
        }
    }

    @Test
    void socketShutdownPadsBufferedBytesBeforeFin() throws Exception {
        try (var neta = new NetManager(); var server = new java.net.ServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(5000);
            ProtoInitializer init = ctx -> ctx.nextDuplex("base64", new Base64Duplex());
            NetChannel channel = neta.connectSync(server.getLocalSocketAddress(), init, TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                channel.sendData(buf("a")).get(5, TimeUnit.SECONDS);
                channel.flush().get(5, TimeUnit.SECONDS);
                channel.sendData(buf("b")).get(5, TimeUnit.SECONDS);
                channel.shutdownOutput().get(5, TimeUnit.SECONDS);
                assertArrayEquals("YWI=".getBytes(US_ASCII), peer.getInputStream().readAllBytes());
            }
        }
    }

    private static byte[] transform(ProtoHandler<ByteBuf, ByteBuf> handler, byte[] bytes, int stride) throws Throwable {
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<ByteBuf>(1);
        var result = new ByteArrayOutputStream();
        try {
            int offset = 0;
            do {
                int end = Math.min(bytes.length, offset + stride);
                ByteBuf part = ByteBuf.wrap(Arrays.copyOfRange(bytes, offset, end));
                assertTrue(src.offerMessage(end == bytes.length ? ByteBuf.last(part) : part));
                while (src.hasMore()) {
                    handler.onMessage(null, src, dst);
                    if (dst.hasMore()) {
                        try (ByteBuf buffer = dst.takeMessage()) {
                            assertEquals(end == bytes.length && !src.hasMore(), buffer.isLast());
                            byte[] block = new byte[buffer.readableBytes()];
                            buffer.readBytes(block);
                            result.writeBytes(block);
                        }
                    }
                }
                offset = end;
            } while (offset < bytes.length);
            return result.toByteArray();
        } finally {
            src.clearAndRelease();
            dst.clearAndRelease();
        }
    }

    private static ByteBuf buf(String s) {
        return ByteBuf.wrap(s.getBytes(US_ASCII));
    }

    private static String take(ProtoQueue<ByteBuf> dst) {
        ByteBuf output = dst.takeMessage();
        try {
            return output.getString(0, output.readableBytes(), US_ASCII);
        } finally {
            output.release();
        }
    }
}
