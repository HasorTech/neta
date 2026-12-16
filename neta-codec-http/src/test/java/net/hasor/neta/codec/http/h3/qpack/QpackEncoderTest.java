/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3.qpack;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.h3.Http3ErrorCode;
import net.hasor.neta.codec.http.h3.QpackDecoder;
import net.hasor.neta.codec.http.h3.QpackDecoderStreamException;
import net.hasor.neta.codec.http.h3.QpackEncoder;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * RFC 9204 编码侧的行为：静态表和字面量的表示、动态表同步、阻塞额度、驱逐约束，以及 decoder stream 指令的校验。
 */
class QpackEncoderTest extends QpackTestSupport {
    private static final String[] NAMES  = { "x-a", "x-b", "x-c", "content-type", "user-agent", "accept", ":path", "custom-key" };
    private static final String[] VALUES = { "1", "2", "hello", "application/json", "Mozilla/5.0", "/index.html", "/", "custom-value", "text/html" };

    /** 把字段区段交给解码器，按顺序返回 {@code name=value}，带 N 位的字段以 {@code n} 结尾。 */
    private static List<String> decodeWithFlags(QpackDecoder decoder, long streamId, byte[] section) {
        List<String> seen = new ArrayList<>();
        assertNotNull(decoder.decodeSection(streamId, section, 0, section.length, (name, value, sensitive, staticName) -> {
            seen.add(name + "=" + value + (sensitive ? " n" : ""));
            return true;
        }));
        return seen;
    }

    @Test
    void staticTableAndPlainLiterals() {
        QpackEncoder encoder = new QpackEncoder(4096, false);
        byte[] section = encoder.encode(headers(":method", "GET", ":path", "/index.html", ":scheme", "https"));
        assertArrayEquals(hex("00 00 d1 51 0b 2f69 6e64 6578 2e68 746d 6c d7"), section);
        assertNull(encoder.takeInstructions());
    }

    @Test
    void staticTableAndHuffmanLiterals() {
        QpackEncoder encoder = new QpackEncoder(4096, true);
        byte[] section = encoder.encode(headers(":authority", "www.example.com", "custom-key", "custom-value"));
        // The Huffman strings are the vectors of RFC 7541 Sections C.4.1 and C.4.2.
        assertArrayEquals(hex("00 00 50 8c f1e3 c2e5 f23a 6ba0 ab90 f4ff 2f 01 25a8 49e9 5ba9 7d7f 89 25a8 49e9 5bb8 e8b4 bf"), section);
    }

    @Test
    void fieldNamesAreLowerCasedOutsideOfAConnection() {
        QpackEncoder encoder = new QpackEncoder(4096, false);
        byte[] section = encoder.encode(headers("X-Mixed-Case", "Value", "Accept", "text/html"));
        assertArrayEquals(hex("00 00"//
                + " 27 05 782d 6d69 7865 642d 6361 7365 05 5661 6c75 65" // x-mixed-case: Value
                + " 5f 0e 09 7465 7874 2f68 746d 6c"), section); // accept = static name 29
    }

    @Test
    void emptyFieldSectionIsAPairOfZeroOctets() {
        QpackEncoder encoder = new QpackEncoder(4096, true);
        byte[] section = encoder.encode(new DefaultHttpHeaders());
        assertArrayEquals(hex("00 00"), section);
        assertEquals(0, new QpackDecoder().decode(section, 0, section.length).headerSize());
    }

    @Test
    void huffmanIsUsedOnlyWhenItShortensTheLiteral() {
        HttpHeaders shortValue = headers("x-a", "0");
        HttpHeaders longValue = headers("x-a", "https://www.example.com");
        QpackEncoder plain = new QpackEncoder(0, false);
        QpackEncoder huffman = new QpackEncoder(0, true);

        // '0' has a five bit code, so Huffman coding would not save an octet.
        assertArrayEquals(plain.encode(shortValue), huffman.encode(shortValue));
        // The value of RFC 7541 Section C.6.1 shrinks from 23 octets to 17.
        assertEquals(plain.encode(longValue).length - 6, huffman.encode(longValue).length);
        assertEquals(List.of("x-a=https://www.example.com"), decodeWithFlags(new QpackDecoder(), 0, huffman.encode(longValue)));
    }

    @Test
    void dynamicTableIsNotUsedWhenThePeerForbidsBlocking() {
        for (int capacity : new int[] { 0, 4096 }) {
            QpackEncoder encoder = new QpackEncoder(0, false);
            encoder.configure(capacity, 0);
            byte[] section = encoder.encodeSection(0, headers("x-custom", "value"));
            assertNull(encoder.takeInstructions());
            assertEquals(0, encoder.dynamicTable().insertCount());
            assertArrayEquals(hex("00 00 27 01 782d 6375 7374 6f6d 05 7661 6c75 65"), section);
            assertEquals(0, encoder.pendingSectionCount());
        }
    }

    @Test
    void blockedStreamsLimitBoundsTheRiskOfBlocking() {
        QpackEncoder encoder = new QpackEncoder(0, false);
        encoder.configure(4096, 1);
        HttpHeaders headers = headers("x-custom", "value");

        // The first field section announces the capacity, inserts the entry and references it.
        assertArrayEquals(hex("02 00 80"), encoder.encodeSection(0, headers));
        assertArrayEquals(hex("3fe1 1f 48 782d 6375 7374 6f6d 05 7661 6c75 65"), encoder.takeInstructions());
        assertEquals(1, encoder.blockingSectionCount());
        assertEquals(1, encoder.pendingSectionCount());

        // The budget of one stream is used up, so the next field section cannot risk blocking the peer.
        assertArrayEquals(hex("00 00 27 01 782d 6375 7374 6f6d 05 7661 6c75 65"), encoder.encodeSection(4, headers));
        assertNull(encoder.takeInstructions());
        assertEquals(1, encoder.dynamicTable().insertCount());

        // Section Acknowledgment for stream 0: the insertion is now known to have arrived.
        encoder.receiveDecoderStream(hex("80"), 0, 1);
        assertEquals(1, encoder.knownReceivedCount());
        assertEquals(0, encoder.blockingSectionCount());
        assertEquals(0, encoder.pendingSectionCount());

        // The acknowledged entry is referenced without any risk of blocking.
        assertArrayEquals(hex("02 00 80"), encoder.encodeSection(8, headers));
        assertNull(encoder.takeInstructions());
        assertEquals(0, encoder.blockingSectionCount());
        assertEquals(1, encoder.pendingSectionCount());
    }

    @Test
    void insertCountIncrementAcknowledgesInsertionsWithoutAcknowledgingTheSection() {
        QpackEncoder encoder = new QpackEncoder(0, false);
        encoder.configure(4096, 1);
        encoder.encodeSection(0, headers("x-custom", "value"));
        encoder.takeInstructions();

        encoder.receiveDecoderStream(hex("01"), 0, 1); // Insert Count Increment (1)
        assertEquals(1, encoder.knownReceivedCount());
        assertEquals(0, encoder.blockingSectionCount());
        // The reference of stream 0 is still outstanding.
        assertEquals(1, encoder.pendingSectionCount());

        encoder.receiveDecoderStream(hex("40"), 0, 1); // Stream Cancellation (stream 0)
        assertEquals(0, encoder.pendingSectionCount());
        // A cancellation does not acknowledge any insertion.
        assertEquals(1, encoder.knownReceivedCount());
    }

    @Test
    void referencedEntriesAreNeverEvicted() {
        Loopback loop = new Loopback(128, 2, false);
        String value = "v".repeat(28); // together with a four octet name an entry takes 64 octets

        byte[] first = loop.encoder.encodeSection(0, headers("x-aa", value));
        assertArrayEquals(hex("02 00 80"), first);
        loop.flush();
        assertEquals(1, loop.encoder.knownReceivedCount());
        assertEquals(0, loop.encoder.blockingSectionCount());
        assertEquals(1, loop.encoder.pendingSectionCount());

        byte[] second = loop.encoder.encodeSection(4, headers("x-bb", value));
        assertArrayEquals(hex("03 00 80"), second); // Required Insert Count = 2, Base = 2, dynamic index 0
        loop.flush();
        assertEquals(2, loop.encoder.dynamicTable().length());
        assertEquals(128, loop.encoder.dynamicTable().currentSize());
        assertEquals(2, loop.encoder.knownReceivedCount());

        // A third entry only fits by evicting, and both entries are still referenced by unacknowledged field sections.
        byte[] third = loop.encoder.encodeSection(8, headers("x-cc", value));
        assertNull(loop.encoder.takeInstructions());
        assertEquals(2, loop.encoder.dynamicTable().length());
        assertArrayEquals(hex("00 00 24 782d 6363 1c " + "76".repeat(28)), third);
        assertFields(headers("x-cc", value), loop.decoder.decodeSection(8, third, 0, third.length, null));

        // Abandoning stream 0 releases its reference, and the oldest entry becomes evictable.
        loop.decoder.cancelStream(0);
        loop.flush();
        assertEquals(1, loop.encoder.pendingSectionCount());

        byte[] fourth = loop.encoder.encodeSection(12, headers("x-dd", value));
        assertArrayEquals(hex("04 00 80"), fourth); // Required Insert Count = 3, Base = 3, dynamic index 0
        loop.flush();
        assertEquals(2, loop.encoder.dynamicTable().length());
        assertEquals(1, loop.encoder.dynamicTable().droppedCount());
        assertNull(loop.encoder.dynamicTable().get(0));
        assertEquals("x-bb", loop.encoder.dynamicTable().get(1).name());
        assertEquals("x-dd", loop.encoder.dynamicTable().get(2).name());

        // The decoder's copy of the table made the same evictions.
        assertFields(headers("x-bb", value), loop.decoder.decodeSection(4, second, 0, second.length, null));
        assertFields(headers("x-dd", value), loop.decoder.decodeSection(12, fourth, 0, fourth.length, null));
        assertNull(loop.decoder.dynamicTable().get(0));
    }

    @Test
    void laterInsertionEvictsAnEarlierMatchInTheSameSection() {
        // 表只能放下一条，先让双方确认 x-a，使它可以被驱逐。
        Loopback loop = new Loopback(36, 1, false);
        HttpHeaders first = headers("x-a", "1");
        HttpHeaders next = headers("x-a", "1", "x-b", "2");
        try {
            loop.exchange(0, first).release();

            // x-a 命中后又被 x-b 驱逐，写出时必须回退为字面量。
            HttpHeaders decoded = loop.exchange(4, next);
            try {
                assertFields(next, decoded);
                assertEquals(1, loop.encoder.dynamicTable().droppedCount());
                assertEquals(1, loop.decoder.dynamicTable().droppedCount());
                assertEquals(0, loop.encoder.pendingSectionCount());
            } finally {
                decoded.release();
            }
        } finally {
            first.release();
            next.release();
            loop.encoder.release();
            loop.decoder.release();
        }
    }

    @Test
    void entriesLargerThanTheTableAreSentAsLiterals() {
        QpackEncoder encoder = new QpackEncoder(0, false);
        encoder.configure(40, 1);
        // 10 + 12 + 32 octets do not fit into 40; only the capacity is announced.
        assertArrayEquals(hex("00 00 27 03 782d 6269 672d 6e61 6d65 0c 3078 2d62 6967 2d76 616c 7565"), encoder.encodeSection(0, headers("x-big-name", "0x-big-value")));
        assertArrayEquals(hex("3f 09"), encoder.takeInstructions());
        assertEquals(0, encoder.dynamicTable().insertCount());
    }

    @Test
    void anEntryThatExactlyFillsTheTableIsInserted() {
        QpackEncoder encoder = new QpackEncoder(0, false);
        encoder.configure(54, 1);
        assertArrayEquals(hex("02 00 80"), encoder.encodeSection(0, headers("x-big-name", "0x-big-value")));
        assertArrayEquals(hex("3f 17 4a 782d 6269 672d 6e61 6d65 0c 3078 2d62 6967 2d76 616c 7565"), encoder.takeInstructions());
        assertEquals(54, encoder.dynamicTable().currentSize());
    }

    @Test
    void newValuesForIndexedNamesUseNameReferences() {
        QpackEncoder encoder = new QpackEncoder(0, false);
        encoder.configure(64, 1);

        // Insert With Literal Name: 01 H name_length(5+).
        assertArrayEquals(hex("02 00 80"), encoder.encodeSection(0, headers("x-a", "1")));
        assertArrayEquals(hex("3f 21 43 782d 61 01 31"), encoder.takeInstructions());
        encoder.receiveDecoderStream(hex("80"), 0, 1);

        // Same name with a value that cannot be indexed: Literal Field Line with a dynamic name reference.
        assertArrayEquals(hex("02 00 40 28 " + "76".repeat(40)), encoder.encodeSection(4, headers("x-a", "v".repeat(40))));
        assertNull(encoder.takeInstructions());
        // The reference is acknowledged, but it still keeps the entry from being evicted.
        assertEquals(0, encoder.blockingSectionCount());
        assertEquals(1, encoder.pendingSectionCount());
        encoder.receiveDecoderStream(hex("84"), 0, 1);
        assertEquals(0, encoder.pendingSectionCount());
    }

    @Test
    void insertWithDynamicAndStaticNameReferences() {
        QpackEncoder encoder = new QpackEncoder(0, false);
        encoder.configure(4096, 16);

        assertArrayEquals(hex("02 00 80"), encoder.encodeSection(0, headers("x-a", "1")));
        assertArrayEquals(hex("3fe1 1f 43 782d 61 01 31"), encoder.takeInstructions());
        encoder.receiveDecoderStream(hex("80"), 0, 1);

        // Insert With Name Reference, dynamic table, relative index 0.
        assertArrayEquals(hex("03 00 80"), encoder.encodeSection(4, headers("x-a", "2")));
        assertArrayEquals(hex("80 01 32"), encoder.takeInstructions());

        // Insert With Name Reference, static table, name index 44 (content-type).
        assertArrayEquals(hex("04 00 80"), encoder.encodeSection(8, headers("content-type", "application/vnd.test")));
        assertArrayEquals(hex("ec 14 6170 706c 6963 6174 696f 6e2f 766e 642e 7465 7374"), encoder.takeInstructions());
    }

    @Test
    void sensitiveFieldsAreSentAsLiteralsWithTheNeverIndexedBit() {
        QpackEncoder encoder = new QpackEncoder(0, true);
        encoder.configure(4096, 16);
        QpackDecoder decoder = new QpackDecoder(4096, Integer.MAX_VALUE);
        decoder.setBlockedStreamsLimit(16);

        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        headers.addHeader("authorization", "Bearer secret", true);
        headers.addHeader("x-secret", "s3cr3t", true);
        headers.addHeader("accept", "text/html");

        byte[] section = encoder.encodeSection(0, headers);
        // Only the ordinary field is indexed; the two sensitive ones stay out of the dynamic table.
        byte[] instructions = encoder.takeInstructions();
        assertArrayEquals(hex("3fe1 1f"), Arrays.copyOf(instructions, 3)); // Set Dynamic Table Capacity = 4096
        decoder.receiveEncoderStream(instructions, 0, instructions.length);
        assertEquals(1, encoder.dynamicTable().insertCount());
        assertEquals("accept", encoder.dynamicTable().get(0).name());
        // A static name reference for "authorization" (index 84), with N = 1.
        assertArrayEquals(hex("7f 45"), new byte[] { section[2], section[3] });
        assertEquals(List.of("authorization=Bearer secret n", "x-secret=s3cr3t n", "accept=text/html"), decodeWithFlags(decoder, 0, section));
    }

    @Test
    void duplicatesOfTheSameNameAreIndexedSeparately() {
        Loopback loop = new Loopback(4096, 16, false);
        HttpHeaders headers = headers("set-cookie", "a=1", "set-cookie", "b=2", "set-cookie", "a=1", "x-multi", "1", "x-multi", "1");
        byte[] section = loop.encoder.encodeSection(0, headers);
        // Three entries are inserted and every field line is a reference into the dynamic table.
        assertArrayEquals(hex("04 00 82 81 82 80 80"), section);
        assertFields(headers, loop.exchange(0, headers));
        assertEquals(3, loop.decoder.dynamicTable().insertCount());
    }

    @Test
    void roundTripsRandomFieldSectionsThroughTheDynamicTable() {
        long[] streams = { 0, 4, 8, 12 };
        for (boolean huffman : new boolean[] { false, true }) {
            for (int[] limits : new int[][] { { 4096, 16 }, { 128, 1 }, { 220, 2 }, { 96, 0 } }) {
                Loopback loop = new Loopback(limits[0], limits[1], huffman);
                Random random = new Random(9204L + limits[0] + (huffman ? 1 : 0));
                for (int round = 0; round < 300; round++) {
                    int count = 1 + random.nextInt(8);
                    DefaultHttpHeaders headers = new DefaultHttpHeaders();
                    for (int i = 0; i < count; i++) {
                        String value = random.nextInt(4) == 0 ? "r" + random.nextInt(1000) : VALUES[random.nextInt(VALUES.length)];
                        headers.addHeader(NAMES[random.nextInt(NAMES.length)], value);
                    }
                    HttpHeaders decoded = loop.exchange(streams[random.nextInt(streams.length)], headers);
                    assertNotNull(decoded, "round " + round);
                    assertFields(headers, decoded);
                    assertEquals(0, loop.encoder.blockingSectionCount());
                    assertEquals(0, loop.encoder.pendingSectionCount());
                    assertEquals(loop.decoder.dynamicTable().insertCount(), loop.encoder.knownReceivedCount());
                }
            }
        }
    }

    @Test
    void requiredInsertCountWrapsLikeTheEncodingRequires() {
        // A table of 128 octets holds at most four entries, so the Required Insert Count is encoded modulo eight.
        Loopback loop = new Loopback(128, 16, false);
        for (int i = 0; i < 40; i++) {
            HttpHeaders headers = headers("x-k" + (i % 2), "v" + i);
            byte[] section = loop.encoder.encodeSection(i * 4, headers);
            assertEquals(((i + 1) % 8) + 1, section[0] & 0xFF); // (i + 1) modulo eight, plus one
            assertEquals(0x00, section[1] & 0xFF);              // Base equals the count, so Sign = 0 and Delta Base = 0
            HttpHeaders decoded = loop.decoder.decodeSection(i * 4, section, 0, section.length, null);
            loop.flush();
            if (decoded == null) {
                decoded = loop.decoder.decodeSection(i * 4, section, 0, section.length, null);
                loop.flush();
            }
            assertFields(headers, decoded);
            assertEquals(i + 1, loop.decoder.dynamicTable().insertCount());
            assertEquals(i + 1, loop.encoder.knownReceivedCount());
        }
    }

    @Test
    void decoderInstructionsAreValidated() {
        QpackEncoder encoder = new QpackEncoder(0, false);
        encoder.configure(4096, 1);

        // Nothing was ever sent on stream 0, and no insertion was ever sent.
        assertThrows(QpackDecoderStreamException.class, () -> encoder.receiveDecoderStream(hex("80"), 0, 1));
        assertThrows(QpackDecoderStreamException.class, () -> encoder.receiveDecoderStream(hex("01"), 0, 1));

        encoder.encodeSection(0, headers("x-custom", "value"));
        encoder.takeInstructions();
        // An Insert Count Increment of zero, and one that exceeds the single insertion that was sent.
        assertThrows(QpackDecoderStreamException.class, () -> encoder.receiveDecoderStream(hex("00"), 0, 1));
        assertThrows(QpackDecoderStreamException.class, () -> encoder.receiveDecoderStream(hex("02"), 0, 1));
        // A field section on a stream that never carried one.
        assertThrows(QpackDecoderStreamException.class, () -> encoder.receiveDecoderStream(hex("84"), 0, 1));

        encoder.receiveDecoderStream(hex("01"), 0, 1);
        assertEquals(1, encoder.knownReceivedCount());
        encoder.receiveDecoderStream(hex("80"), 0, 1);
        assertEquals(0, encoder.pendingSectionCount());
        // Every field section with dynamic references on stream 0 was already acknowledged.
        assertEquals(Http3ErrorCode.QPACK_DECODER_STREAM_ERROR, assertThrows(QpackDecoderStreamException.class, () -> encoder.receiveDecoderStream(hex("80"), 0, 1)).errorCode());

        // A stream that only ever carried literals is never acknowledged.
        encoder.encodeSection(4, headers(":method", "GET"));
        assertThrows(QpackDecoderStreamException.class, () -> encoder.receiveDecoderStream(hex("84"), 0, 1));
    }

    @Test
    void streamCancellationForAnUnknownStreamIsAccepted() {
        QpackEncoder encoder = new QpackEncoder(0, false);
        encoder.configure(4096, 1);
        encoder.receiveDecoderStream(hex("40"), 0, 1); // the peer abandoned a stream that only carried literals
        assertEquals(0, encoder.knownReceivedCount());
    }

    @Test
    void decoderInstructionsMayArriveOneOctetAtATime() {
        QpackEncoder encoder = new QpackEncoder(0, false);
        encoder.configure(4096, 16);
        encoder.encodeSection(300, headers("x-custom", "value"));
        encoder.takeInstructions();

        byte[] acknowledgment = hex("ff ad 01"); // Section Acknowledgment (stream 300)
        for (int i = 0; i < acknowledgment.length; i++) {
            encoder.receiveDecoderStream(acknowledgment, i, 1);
        }
        assertEquals(1, encoder.knownReceivedCount());
        assertEquals(0, encoder.pendingSectionCount());
    }

    @Test
    void endlessDecoderInstructionIsRejected() {
        QpackEncoder encoder = new QpackEncoder(0, false);
        byte[] endless = new byte[32];
        for (int i = 0; i < endless.length; i++) {
            endless[i] = (byte) 0x80; // a prefix integer that never ends
        }
        // Every prefix integer fits into ten octets, so a longer partial instruction is invalid.
        assertThrows(QpackDecoderStreamException.class, () -> encoder.receiveDecoderStream(endless, 0, endless.length));
    }

    @Test
    void capacityIsAnnouncedBeforeTheFirstInsertion() {
        QpackEncoder encoder = new QpackEncoder(0, false);
        encoder.configure(220, 16);

        assertArrayEquals(hex("02 00 80"), encoder.encodeSection(0, headers("custom-key", "custom-value")));
        // Set Dynamic Table Capacity = 220, then Insert With Literal Name.
        assertArrayEquals(hex("3fbd 01 4a 6375 7374 6f6d 2d6b 6579 0c 6375 7374 6f6d 2d76 616c 7565"), encoder.takeInstructions());

        // The capacity is announced only once; the second entry reuses the name of the first.
        assertArrayEquals(hex("03 00 80"), encoder.encodeSection(4, headers("custom-key", "custom-value-2")));
        assertArrayEquals(hex("80 0e 6375 7374 6f6d 2d76 616c 7565 2d32"), encoder.takeInstructions());
    }

    @Test
    void capacityIsReducedOnlyWhenNoReferenceWouldBeOrphaned() {
        QpackEncoder encoder = new QpackEncoder(0, false);
        encoder.configure(220, 16);
        // custom-key = custom-value takes 54 octets.
        assertArrayEquals(hex("02 00 80"), encoder.encodeSection(0, headers("custom-key", "custom-value")));
        encoder.takeInstructions();

        // The peer lowers its capacity below the size of the referenced entry.
        encoder.configure(40, 16);
        assertNull(encoder.takeInstructions());
        assertEquals(220, encoder.dynamicTable().maxSize());

        // Insertions are suspended until the reduction has been announced.
        assertArrayEquals(hex("00 00 27 00 782d 6f74 6865 72 05 7661 6c75 65"), encoder.encodeSection(4, headers("x-other", "value")));
        assertNull(encoder.takeInstructions());

        encoder.receiveDecoderStream(hex("80"), 0, 1); // Section Acknowledgment (stream 0)
        assertArrayEquals(hex("3f 09"), encoder.takeInstructions()); // Set Dynamic Table Capacity = 40
        assertEquals(40, encoder.dynamicTable().maxSize());
        assertEquals(0, encoder.dynamicTable().length());
    }

    @Test
    void releaseDropsAllState() {
        QpackEncoder encoder = new QpackEncoder(0, false);
        encoder.configure(4096, 16);
        encoder.encodeSection(0, headers("x-custom", "value"));
        encoder.takeInstructions();
        encoder.release();
        assertEquals(0, encoder.dynamicTable().insertCount());
        assertEquals(0, encoder.dynamicTable().length());
        assertEquals(0, encoder.pendingSectionCount());
        assertEquals(0, encoder.knownReceivedCount());
        assertNull(encoder.takeInstructions());
    }
}
