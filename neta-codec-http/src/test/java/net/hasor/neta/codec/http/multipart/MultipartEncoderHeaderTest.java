/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.multipart;
import java.nio.charset.Charset;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class MultipartEncoderHeaderTest {
    @Test
    public void validMetadataAndBodyLineBreaksRemainUnchanged() {
        String body = "first\r\nX-Body: value\nlast";
        MultipartEncoder encoder = new MultipartEncoder("boundary", StandardCharsets.UTF_8);
        encoder.addField("caf\u00e9; tab\tname", body);
        encoder.addFile("file", null, "text/plain;\tcharset=UTF-8", new byte[0]);
        String wire = new String(encoder.encode(), StandardCharsets.UTF_8);
        assertTrue(wire.contains("name=\"caf\u00e9; tab\tname\"\r\n\r\n" + body + "\r\n"), wire);
        assertTrue(wire.contains("Content-Type: text/plain;\tcharset=UTF-8\r\n"), wire);
        assertFalse(wire.contains("filename="), wire);
    }

    @Test
    public void repeatedEncodingPreservesTheBorrowedPayloadPosition() {
        ByteBuf content = ByteBuf.wrap("prefixvalue".getBytes(StandardCharsets.UTF_8));
        content.skipReadableBytes(6);
        DefaultFileUpload part = new DefaultFileUpload("field", content);
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();

        try {
            MultipartEncoder encoder = new MultipartEncoder("boundary", StandardCharsets.UTF_8).addPart(part);
            byte[] first = encoder.encode();
            assertArrayEquals(first, encoder.encode());
            assertTrue(new String(first, StandardCharsets.UTF_8).contains("\r\n\r\nvalue\r\n--boundary--"));
            assertEquals(6, content.readerIndex());
            assertEquals(1, content.refCnt());
            assertEquals(allocations, metric.totalActiveAllocations());
            assertEquals(bytes, metric.totalActiveBytes());
        } finally {
            part.release();
        }
    }

    @Test
    public void quotedParametersEscapeQuotesAndBackslashes() {
        MultipartEncoder encoder = new MultipartEncoder("boundary", StandardCharsets.UTF_8);
        encoder.addField("a\"\\b", "value");
        encoder.addFile("file", "a\"\\b.txt", "application/octet-stream", new byte[] { 1 });
        String wire = new String(encoder.encode(), StandardCharsets.UTF_8);
        assertTrue(wire.contains("name=\"a\\\"\\\\b\"\r\n"), wire);
        assertTrue(wire.contains("filename=\"a\\\"\\\\b.txt\"\r\n"), wire);
    }

    @Test
    public void fieldNamesRejectControlCharactersWithoutChangingTheEncoder() {
        for (char c : new char[] { '\r', '\n', 0, 1, 11, 12, 31, 127 }) {
            MultipartEncoder encoder = new MultipartEncoder("boundary", StandardCharsets.UTF_8).addField("good", "value");
            byte[] before = encoder.encode();
            assertThrows(IllegalArgumentException.class, () -> encoder.addField("bad" + c + "name", "value"));
            assertArrayEquals(before, encoder.encode());
        }
    }

    @Test
    public void filenamesRejectControlCharactersWithoutChangingTheEncoder() {
        for (char c : new char[] { '\r', '\n', 0, 1, 11, 12, 31, 127 }) {
            MultipartEncoder encoder = new MultipartEncoder("boundary", StandardCharsets.UTF_8).addField("good", "value");
            byte[] before = encoder.encode();
            assertThrows(IllegalArgumentException.class, () -> encoder.addFile("file", "bad" + c + "file", "text/plain", new byte[0]));
            assertArrayEquals(before, encoder.encode());
        }
    }

    @Test
    public void contentTypeCannotInjectAnotherPartHeader() {
        for (String type : new String[] { "text/plain\r\nX-Injected: yes", "text/plain\nX-Injected: yes", "text/\0plain", "text/\u007fplain" }) {
            MultipartEncoder encoder = new MultipartEncoder("boundary", StandardCharsets.UTF_8).addField("good", "value");
            byte[] before = encoder.encode();
            assertThrows(IllegalArgumentException.class, () -> encoder.addFile("file", "file.txt", type, new byte[0]));
            assertArrayEquals(before, encoder.encode());
        }
    }

    @Test
    public void borrowedPartMetadataIsValidatedWithoutTakingOwnership() {
        ByteBuf content = ByteBuf.wrap(new byte[] { 0, 1, 2 });
        content.skipReadableBytes(1);
        DefaultFileUpload part = new DefaultFileUpload("field", "bad\r\nX: yes", "text/plain", content, null);
        try {
            MultipartEncoder encoder = new MultipartEncoder("boundary", StandardCharsets.UTF_8);
            assertThrows(IllegalArgumentException.class, () -> encoder.addPart(part));
            assertEquals(1, content.refCnt());
            assertEquals(1, content.readerIndex());
            encoder.addField("good", "value");
            assertFalse(new String(encoder.encode(), StandardCharsets.UTF_8).contains("X: yes"));
        } finally {
            part.release();
        }
    }

    @Test
    public void encodingFailureReleasesTheOutputButNotTheBorrowedInput() {
        IllegalStateException failure = new IllegalStateException("injected charset failure");
        Charset broken = new Charset("broken-multipart-test", null) {
            @Override
            public boolean contains(Charset other) {
                return false;
            }

            @Override
            public CharsetDecoder newDecoder() {
                throw failure;
            }

            @Override
            public CharsetEncoder newEncoder() {
                throw failure;
            }
        };
        ByteBuf content = ByteBuf.wrap(new byte[] { 1, 2 });
        DefaultFileUpload part = new DefaultFileUpload("field", content);
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();

        try {
            MultipartEncoder encoder = new MultipartEncoder("boundary", broken).addPart(part);
            assertSame(failure, assertThrows(IllegalStateException.class, encoder::encodeToBuf));
            assertEquals(1, content.refCnt());
            assertEquals(0, content.readerIndex());
            assertEquals(allocations, metric.totalActiveAllocations());
            assertEquals(bytes, metric.totalActiveBytes());
        } finally {
            part.release();
        }
    }
}
