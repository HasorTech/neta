/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.coding;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.zip.CRC32;
import java.util.zip.Deflater;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.GZIPOutputStream;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.codec.http.HttpBodyCoding;
import net.hasor.neta.codec.http.HttpBodyCodingDecoder;
import net.hasor.neta.codec.http.HttpBodyCodingDecoder.DecodingStream;
import net.hasor.neta.codec.http.HttpProtocolException;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpBodyCodingDecoderTest {
    private static final byte[] MIME = "--range\r\nContent-Range: bytes 0-2/10\r\n\r\nabc\r\n--range--".getBytes(StandardCharsets.US_ASCII);

    @Test
    public void failedFinishClosesDecoderAfterTruncatedSecondMember() throws IOException {
        byte[] complete = gzip(new byte[0]);
        byte[] truncated = concatenate(complete, new byte[] { 0x1f });
        try (DecodingStream decoder = HttpBodyCodingDecoder.openStream(List.of(HttpBodyCoding.GZIP), 0, chunk -> {
            fail("empty gzip member produced output");
        })) {
            accept(decoder, truncated, 0, truncated.length);

            HttpProtocolException failure = assertThrows(HttpProtocolException.class, decoder::finish);
            assertTrue(failure.getMessage().contains("truncated"));
            assertThrows(IllegalStateException.class, decoder::finish);
        }
    }

    @Test
    public void gzipOptionalFieldsAndMembersSurviveAnyInputSplit() throws IOException {
        byte[] first = Arrays.copyOfRange(MIME, 0, 17);
        byte[] second = Arrays.copyOfRange(MIME, 17, MIME.length);
        byte[] encoded = concatenate(withGzipMetadata(gzip(first), 5), gzip(new byte[0]), gzip(second));
        for (int split = 0; split <= encoded.length; split++) {
            assertArrayEquals(MIME, decode(List.of(HttpBodyCoding.GZIP), encoded, split, encoded.length - split));
        }
        assertArrayEquals(MIME, decode(List.of(HttpBodyCoding.GZIP), encoded, 1));
        assertArrayEquals(MIME, decode(List.of(HttpBodyCoding.GZIP), withGzipMetadata(gzip(MIME), 0), 3));
    }

    @Test
    public void mixedCodingChainRemovesOuterStagesFirst() throws IOException {
        assertEquals(HttpBodyCoding.GZIP, HttpBodyCoding.fromToken("X-GZiP"));
        assertEquals(HttpBodyCoding.DEFLATE, HttpBodyCoding.fromToken("DeFlAtE"));
        assertNull(HttpBodyCoding.fromToken("custom"));

        byte[] body = new byte[144 * 1024 + 3];
        new Random(4).nextBytes(body);
        Arrays.fill(body, 8192, 116 * 1024, (byte) 'x');
        byte[] encoded = gzip(deflate(withGzipMetadata(gzip(body), 8400), false, null));
        List<HttpBodyCoding> order = List.of(HttpBodyCoding.GZIP, HttpBodyCoding.DEFLATE, HttpBodyCoding.GZIP);
        assertArrayEquals(body, decode(order, encoded, 8192));
        assertArrayEquals(body, decode(order, encoded, 499));
        assertThrows(HttpProtocolException.class, () -> decode(List.of(HttpBodyCoding.DEFLATE, HttpBodyCoding.GZIP, HttpBodyCoding.GZIP), encoded, 512));
    }

    @Test
    public void gzipRejectsDamagedHeadersTrailersAndIncompleteMembers() throws IOException {
        byte[] plainGzip = gzip(MIME);
        byte[] decorated = withGzipMetadata(plainGzip, 5);
        int headerChecksum = decorated.length - plainGzip.length + 8;
        for (int offset : new int[] { 0, 1, 2, headerChecksum, decorated.length - 8, decorated.length - 4 }) {
            byte[] invalid = decorated.clone();
            invalid[offset] ^= 1;
            assertThrows(HttpProtocolException.class, () -> decode(List.of(HttpBodyCoding.GZIP), invalid, 1));
        }
        byte[] reserved = decorated.clone();
        reserved[3] |= 0x20;
        assertThrows(HttpProtocolException.class, () -> decode(List.of(HttpBodyCoding.GZIP), reserved, 2));
        assertThrows(HttpProtocolException.class, () -> decode(List.of(HttpBodyCoding.GZIP), concatenate(plainGzip, new byte[] { 0 }), 4));
        assertThrows(HttpProtocolException.class, () -> decode(List.of(HttpBodyCoding.GZIP), concatenate(plainGzip, new byte[] { 0x1f }), 4));
        checkEveryTruncation(HttpBodyCoding.GZIP, decorated);
    }

    @Test
    public void deflateRequiresOneCompleteZlibStream() throws IOException {
        byte[] zlib = deflate(MIME, false, null);
        for (int split = 0; split <= zlib.length; split++) {
            assertArrayEquals(MIME, decode(List.of(HttpBodyCoding.DEFLATE), zlib, split, zlib.length - split));
        }
        checkEveryTruncation(HttpBodyCoding.DEFLATE, zlib);
        assertThrows(HttpProtocolException.class, () -> decode(List.of(HttpBodyCoding.DEFLATE), deflate(MIME, true, null), 2));
        assertThrows(HttpProtocolException.class, () -> decode(List.of(HttpBodyCoding.DEFLATE), deflate(MIME, false, MIME), 2));
        assertThrows(HttpProtocolException.class, () -> decode(List.of(HttpBodyCoding.DEFLATE), concatenate(zlib, zlib), 2));
        zlib[zlib.length - 1] ^= 1;
        assertThrows(HttpProtocolException.class, () -> decode(List.of(HttpBodyCoding.DEFLATE), zlib, 1));
    }

    @Test
    public void acceptsBorrowedDirectInputAndClosesAfterOutputFailure() throws IOException {
        byte[] encoded = gzip(MIME);
        ByteBuffer direct = ByteBuffer.allocateDirect(encoded.length + 3);
        direct.put(new byte[3]).put(encoded).flip();
        ByteBuf input = ByteBuf.wrap(direct.asReadOnlyBuffer());
        input.skipReadableBytes(3);
        IllegalArgumentException outputFailure = new IllegalArgumentException("consumer failed");
        try (DecodingStream decoder = HttpBodyCodingDecoder.openStream(List.of(HttpBodyCoding.GZIP), 0, decoded -> {
            throw outputFailure;
        })) {
            assertSame(outputFailure, assertThrows(IllegalArgumentException.class, () -> decoder.accept(input)));
            assertThrows(IllegalStateException.class, decoder::finish);
            assertEquals(3, input.readerIndex());
            assertEquals(encoded.length, input.readableBytes());
            assertEquals(1, input.refCnt());
        } finally {
            input.release();
        }
    }

    private static void checkEveryTruncation(HttpBodyCoding coding, byte[] bytes) {
        for (int length = 0; length < bytes.length; length++) {
            byte[] truncated = Arrays.copyOf(bytes, length);
            assertThrows(HttpProtocolException.class, () -> decode(List.of(coding), truncated, 3));
        }
    }

    private static byte[] decode(List<HttpBodyCoding> order, byte[] encoded, int chunkBytes, int... finalChunk) {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        try (DecodingStream decoder = HttpBodyCodingDecoder.openStream(order, 0, chunk -> {
            assertEquals(1, chunk.refCnt());
            assertEquals(0, chunk.readerIndex());
            byte[] bytes = new byte[chunk.readableBytes()];
            chunk.getBytes(0, bytes);
            output.writeBytes(bytes);
        })) {
            if (finalChunk.length == 0) {
                for (int offset = 0; offset < encoded.length; offset += chunkBytes) {
                    accept(decoder, encoded, offset, Math.min(encoded.length - offset, chunkBytes));
                }
            } else {
                accept(decoder, encoded, 0, chunkBytes);
                accept(decoder, encoded, chunkBytes, finalChunk[0]);
            }
            decoder.finish();
            decoder.finish();
        }
        return output.toByteArray();
    }

    private static void accept(DecodingStream decoder, byte[] bytes, int offset, int length) {
        ByteBuf input = ByteBuf.wrap(ByteBuffer.wrap(bytes, offset, length).slice().asReadOnlyBuffer());
        try {
            decoder.accept(input);
            assertEquals(length, input.readableBytes());
            assertEquals(1, input.refCnt());
        } finally {
            input.release();
        }
    }

    private static byte[] gzip(byte[] content) throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(output)) {
            gzip.write(content);
        }
        return output.toByteArray();
    }

    private static byte[] deflate(byte[] content, boolean raw, byte[] dictionary) throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        Deflater compressor = new Deflater(Deflater.DEFAULT_COMPRESSION, raw);
        if (dictionary != null) {
            compressor.setDictionary(dictionary);
        }
        try (DeflaterOutputStream deflate = new DeflaterOutputStream(output, compressor)) {
            deflate.write(content);
        } finally {
            compressor.end();
        }
        return output.toByteArray();
    }

    private static byte[] withGzipMetadata(byte[] gzip, int extraLength) {
        byte[] header = Arrays.copyOf(gzip, 10);
        header[3] = 0x1f;
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        output.writeBytes(header);
        output.write(extraLength & 0xff);
        output.write(extraLength >>> 8);
        if (extraLength > 0) {
            output.write('N');
            output.write('T');
            output.write((extraLength - 4) & 0xff);
            output.write((extraLength - 4) >>> 8);
            output.writeBytes(new byte[extraLength - 4]);
        }
        output.writeBytes("name\0comment\0".getBytes(StandardCharsets.US_ASCII));
        CRC32 checksum = new CRC32();
        checksum.update(output.toByteArray());
        int crc = (int) checksum.getValue();
        output.write(crc & 0xff);
        output.write((crc >>> 8) & 0xff);
        output.write(gzip, 10, gzip.length - 10);
        return output.toByteArray();
    }

    private static byte[] concatenate(byte[]... chunks) {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        for (byte[] chunk : chunks) {
            output.writeBytes(chunk);
        }
        return output.toByteArray();
    }
}
