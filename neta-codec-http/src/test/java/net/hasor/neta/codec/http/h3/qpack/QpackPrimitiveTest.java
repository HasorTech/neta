/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3.qpack;
import net.hasor.neta.codec.http.h3.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * RFC 7541 第 5.1 节的前缀整数（QPACK 原样沿用）、字符串字面量，以及动态表的绝对索引。
 */
class QpackPrimitiveTest extends QpackTestSupport {
    private static final long[] VALUES = { 0, 1, 30, 31, 32, 126, 127, 128, 129, 254, 255, 256, 1337, 16511, 16512, 1L << 31, 1L << 55, (1L << 62) - 1 };

    private static long roundTrip(int prefixBits, long value) {
        QpackWriter writer = new QpackWriter();
        writer.writePrefixed(prefixBits, value);
        byte[] data = writer.take();
        QpackReader reader = new QpackReader();
        reader.reset(data, 0, data.length);
        long decoded = reader.readPrefixed(prefixBits);
        assertEquals(data.length, reader.position(), "prefix " + prefixBits + ", value " + value);
        return decoded;
    }

    @Test
    void prefixedIntegersRoundTripForEveryPrefixLength() {
        for (int prefixBits = 3; prefixBits <= 8; prefixBits++) {
            for (long value : VALUES) {
                assertEquals(value, roundTrip(prefixBits, value), "prefix " + prefixBits);
            }
        }
    }

    @Test
    void rfc7541AppendixCIntegerExamples() {
        QpackWriter writer = new QpackWriter();
        // C.1.1: 10 with a five bit prefix.
        writer.writePrefixed(5, 10);
        // C.1.2: 1337 with a five bit prefix.
        writer.writePrefixed(5, 1337);
        // C.1.3: 42 starting at an octet boundary.
        writer.writePrefixed(8, 42);
        assertArrayEquals(hex("0a 1f9a0a 2a"), writer.take());
    }

    @Test
    void flagsShareTheFirstOctetWithTheInteger() {
        QpackWriter writer = new QpackWriter();
        writer.writePrefixed(6, 17, 0xC0);  // Indexed Field Line, static index 17
        writer.writePrefixed(4, 1, 0x50);   // Literal Field Line, static name index 1
        writer.writePrefixed(4, 84, 0x70);  // the same with N = 1
        writer.writePrefixed(5, 220, 0x20); // Set Dynamic Table Capacity = 220
        assertArrayEquals(hex("d1 51 7f45 3fbd01"), writer.take());
    }

    @Test
    void negativeIntegersAreRejected() {
        QpackWriter writer = new QpackWriter();
        assertThrows(IllegalArgumentException.class, () -> writer.writePrefixed(5, -1));
    }

    @Test
    void integersBeyondSixtyTwoBitsAreRejected() {
        // Eleven continuation octets would carry more than 62 bits in total.
        QpackReader reader = new QpackReader();
        byte[] data = hex("ff ff ff ff ff ff ff ff ff ff 7f");
        reader.reset(data, 0, data.length);
        assertThrows(QpackDecodingException.class, () -> reader.readPrefixed(8));
    }

    @Test
    void incompleteIntegersReportTruncation() {
        QpackReader reader = new QpackReader();
        reader.setIncremental(true);
        reader.reset(hex("1f"), 0, 1);
        assertThrows(QpackReader.Truncated.class, () -> reader.readPrefixed(5));
        // Nothing is consumed, so the caller keeps the octet for the next attempt.
        assertEquals(0, reader.position());
    }

    @Test
    void stringLiteralHeaders() {
        QpackReader reader = new QpackReader();
        byte[] data = hex("2f 01 00 00 00 00 00 00 00 00 0c 05 76 61 6c 75 65");
        reader.reset(data, 0, data.length);
        // 0010 1111 followed by 0000 0001: Huffman coded, eight octets long. Only the header is consumed.
        assertEquals(8, reader.readStringHeader(4));
        assertEquals(2, reader.position());

        // Skip the eight octets of the name; 0000 1100 is plain, twelve octets long.
        reader.position(10);
        assertEquals(12, reader.readStringHeader(8));
        assertEquals(11, reader.position());

        // 0000 0101 followed by five octets.
        assertEquals("value", reader.readString());
        assertEquals(data.length, reader.position());
        assertEquals(0, reader.remaining());
    }

    @Test
    void stringLengthBeyondTheLimitIsRejected() {
        QpackReader reader = new QpackReader();
        reader.setMaxLength(10);
        reader.reset(new byte[] { (byte) 0x8c }, 0, 1);
        assertThrows(QpackDecodingException.class, reader::readStringLength);
    }

    @Test
    void dynamicTableUsesAbsoluteIndexes() {
        QpackDynamicTable table = new QpackDynamicTable(106);
        table.setCapacity(106); // a table starts out empty, the capacity arrives with the encoder stream
        assertEquals(0, table.add(new QpackHeaderField(":authority", "www.example.com")));
        assertEquals(1, table.add(new QpackHeaderField(":path", "/sample/path")));
        assertEquals(2, table.length());
        assertEquals(106, table.currentSize());
        assertEquals(2, table.insertCount());
        assertEquals(0, table.droppedCount());
        assertEquals("www.example.com", table.get(0).value());
        assertEquals("/sample/path", table.get(1).value());
        assertEquals("www.example.com", table.getRelative(1).value());
        assertEquals("/sample/path", table.getRelative(0).value());
        assertNull(table.get(2));
    }

    @Test
    void dynamicTableEvictsTheOldestEntryFirst() {
        QpackDynamicTable table = new QpackDynamicTable(100);
        table.setCapacity(100);
        table.add(new QpackHeaderField(":authority", "www.example.com")); // 57 octets
        table.add(new QpackHeaderField(":path", "/sample/path"));        // 49 octets
        assertEquals(1, table.droppedCount());
        assertEquals(1, table.length());
        assertEquals(49, table.currentSize());
        assertNull(table.get(0));
        assertEquals("/sample/path", table.get(1).value());
        assertEquals(2, table.insertCount());
    }

    @Test
    void dynamicTableCapacityCanBeReducedAndIsBounded() {
        QpackDynamicTable table = new QpackDynamicTable(220);
        table.setCapacity(220);
        table.add(new QpackHeaderField(":authority", "www.example.com"));
        table.add(new QpackHeaderField(":path", "/sample/path"));
        table.setCapacity(100);
        assertEquals(100, table.maxSize());
        assertEquals(220, table.maxCapacity());
        assertEquals(1, table.length());
        assertThrows(IllegalArgumentException.class, () -> table.setCapacity(221));
        assertThrows(IllegalArgumentException.class, () -> table.add(new QpackHeaderField("x", "v".repeat(80))));
    }

    @Test
    void dynamicTableGrowsItsRingBuffer() {
        QpackDynamicTable table = new QpackDynamicTable(1024);
        table.setCapacity(1024);
        for (int i = 0; i < 100; i++) {
            assertEquals(i, table.add(new QpackHeaderField("", "")));
        }
        // The smallest entry takes 32 octets, so 32 of them fit.
        assertEquals(32, table.length());
        assertEquals(68, table.droppedCount());
        assertEquals(100, table.insertCount());
        assertNull(table.get(67));
        assertEquals("", table.get(99).name());
    }

    @Test
    void maxEntriesIsTheCapacityInUnitsOfTheSmallestEntry() {
        assertEquals(6, new QpackDynamicTable(220).maxEntries());
        assertEquals(3, new QpackDynamicTable(100).maxEntries());
        assertEquals(0, new QpackDynamicTable(31).maxEntries());
        assertEquals(4, new QpackDynamicTable(128).maxEntries());
    }
}
