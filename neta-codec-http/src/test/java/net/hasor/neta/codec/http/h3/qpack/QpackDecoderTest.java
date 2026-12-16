/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3.qpack;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpHeaderTooLargeException;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.h3.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * RFC 9204 解码侧的行为：附录 B 的向量、阻塞处理、无效引用，以及 encoder stream 指令的校验。
 */
class QpackDecoderTest extends QpackTestSupport {
    private static final byte[] B2_ENCODER = hex("3fbd01 c00f 7777 772e 6578 616d 706c 652e 636f 6d c10c 2f73 616d 706c 652f 7061 7468");
    private static final byte[] B3_ENCODER = hex("4a63 7573 746f 6d2d 6b65 790c 6375 7374 6f6d 2d76 616c 7565");
    private static final byte[] B5_ENCODER = hex("810d 6375 7374 6f6d 2d76 616c 7565 32");

    /** 附录 B 的例子都使用容量为 220 的动态表。 */
    private static QpackDecoder appendixB() {
        QpackDecoder decoder = new QpackDecoder(220, Integer.MAX_VALUE);
        decoder.receiveEncoderStream(B2_ENCODER, 0, B2_ENCODER.length);
        decoder.receiveEncoderStream(B3_ENCODER, 0, B3_ENCODER.length);
        decoder.takeInstructions();
        return decoder;
    }

    /** 记录 {@link QpackDecoder.FieldSink} 收到的每一个字段。 */
    private static final class RecordingSink implements QpackDecoder.FieldSink {
        final List<String> seen = new ArrayList<>();

        @Override
        public boolean field(String name, String value, boolean sensitive, boolean staticName) {
            this.seen.add(name + "=" + value + " n=" + sensitive + " t=" + staticName);
            return true;
        }
    }

    @Test
    void appendixB1LiteralFieldLineWithNameReference() {
        QpackDecoder decoder = new QpackDecoder(220, Integer.MAX_VALUE);
        byte[] section = hex("0000 510b 2f69 6e64 6578 2e68 746d 6c");
        assertFields(headers(":path", "/index.html"), decoder.decodeSection(0, section, 0, section.length, null));
        // A field section without dynamic table references is not acknowledged.
        assertNull(decoder.takeInstructions());
    }

    @Test
    void appendixB2DynamicTable() {
        QpackDecoder decoder = new QpackDecoder(220, Integer.MAX_VALUE);
        assertEquals(2, decoder.receiveEncoderStream(B2_ENCODER, 0, B2_ENCODER.length));
        assertEquals(220, decoder.dynamicTable().maxSize());
        assertEquals(2, decoder.dynamicTable().insertCount());
        assertEquals("www.example.com", decoder.dynamicTable().get(0).value());
        assertEquals("/sample/path", decoder.dynamicTable().get(1).value());
        assertArrayEquals(hex("02"), decoder.takeInstructions()); // Insert Count Increment (2)

        byte[] section = hex("0381 1011");
        assertFields(headers(":authority", "www.example.com", ":path", "/sample/path"), decoder.decodeSection(4, section, 0, section.length, null));
        assertArrayEquals(hex("84"), decoder.takeInstructions()); // Section Acknowledgment (stream 4)
    }

    @Test
    void appendixB3SpeculativeInsert() {
        QpackDecoder decoder = new QpackDecoder(220, Integer.MAX_VALUE);
        decoder.receiveEncoderStream(B2_ENCODER, 0, B2_ENCODER.length);
        decoder.takeInstructions();

        assertEquals(1, decoder.receiveEncoderStream(B3_ENCODER, 0, B3_ENCODER.length));
        assertEquals(3, decoder.dynamicTable().insertCount());
        assertEquals("custom-key", decoder.dynamicTable().get(2).name());
        assertEquals("custom-value", decoder.dynamicTable().get(2).value());
        assertArrayEquals(hex("01"), decoder.takeInstructions()); // Insert Count Increment (1)
    }

    @Test
    void appendixB4DuplicateAndStreamCancellation() {
        QpackDecoder decoder = appendixB();

        assertEquals(1, decoder.receiveEncoderStream(hex("02"), 0, 1));
        assertEquals(4, decoder.dynamicTable().insertCount());
        assertEquals("www.example.com", decoder.dynamicTable().get(3).value());
        assertArrayEquals(hex("01"), decoder.takeInstructions());

        byte[] section = hex("0500 80 c1 81");
        assertFields(headers(":authority", "www.example.com", ":path", "/", "custom-key", "custom-value"), decoder.decodeSection(8, section, 0, section.length, null));
        assertArrayEquals(hex("88"), decoder.takeInstructions()); // Section Acknowledgment (stream 8)

        decoder.cancelStream(8);
        assertArrayEquals(hex("48"), decoder.takeInstructions()); // Stream Cancellation (stream 8)
    }

    @Test
    void appendixB5InsertEvictsTheOldestEntry() {
        QpackDecoder decoder = appendixB();
        decoder.receiveEncoderStream(hex("02"), 0, 1);

        assertEquals(1, decoder.receiveEncoderStream(B5_ENCODER, 0, B5_ENCODER.length));
        assertEquals(5, decoder.dynamicTable().insertCount());
        assertEquals(1, decoder.dynamicTable().droppedCount());
        assertEquals(4, decoder.dynamicTable().length());
        assertNull(decoder.dynamicTable().get(0));
        assertEquals("custom-value2", decoder.dynamicTable().get(4).value());
        assertArrayEquals(hex("01 01"), decoder.takeInstructions()); // Insert Count Increment for the duplicate and for the new entry
    }

    @Test
    void requiredInsertCountIsReconstructedFromTheWrappedEncoding() {
        // RFC 9204 Section 4.5.1.1: with a table of 100 octets the count is encoded modulo 6.
        QpackDecoder decoder = new QpackDecoder(100, Integer.MAX_VALUE);
        decoder.receiveEncoderStream(hex("3f45"), 0, 2); // Set Dynamic Table Capacity = 100
        byte[] insert = hex("4000"); // Insert With Literal Name: empty name and empty value
        for (int i = 0; i < 10; i++) {
            decoder.receiveEncoderStream(insert, 0, insert.length);
        }
        assertEquals(10, decoder.dynamicTable().insertCount());

        // An encoded value of 4 stands for a Required Insert Count of 9.
        byte[] section = hex("0400");
        assertEquals(0, decoder.decodeSection(0, section, 0, section.length, null).headerSize());
    }

    @Test
    void invalidRequiredInsertCountEncodingsFail() {
        QpackDecoder decoder = new QpackDecoder(220, Integer.MAX_VALUE);
        // With 220 octets the count is encoded modulo 12; 1 stands for 0 or 12, neither of which is possible here.
        assertThrows(QpackDecodingException.class, () -> decoder.decodeSection(0, hex("01 00"), 0, 2, null));
        // 13 is outside the range of the encoding.
        assertThrows(QpackDecodingException.class, () -> decoder.decodeSection(0, hex("0d 00"), 0, 2, null));
        // Without a dynamic table no non-zero count can be valid.
        assertThrows(QpackDecodingException.class, () -> new QpackDecoder(0, Integer.MAX_VALUE).decodeSection(0, hex("01 00"), 0, 2, null));
    }

    @Test
    void truncatedFieldSectionPrefixFails() {
        QpackDecoder decoder = new QpackDecoder(220, Integer.MAX_VALUE);
        assertThrows(QpackDecodingException.class, () -> decoder.decodeSection(0, hex("00"), 0, 1, null));
        assertThrows(QpackDecodingException.class, () -> decoder.decode(hex("02"), 0, 1));
    }

    @Test
    void baseBelowZeroFails() {
        QpackDecoder decoder = appendixB();
        // Required Insert Count = 2, Sign = 1, Delta Base = 2: the Base would be -1.
        byte[] section = hex("02 82");
        assertEquals(Http3ErrorCode.QPACK_DECOMPRESSION_FAILED, assertThrows(QpackDecodingException.class, () -> decoder.decodeSection(0, section, 0, section.length, null)).errorCode());
        // The same holds when the Required Insert Count is zero and no reference is made at all.
        assertThrows(QpackDecodingException.class, () -> decoder.decodeSection(0, hex("00 80"), 0, 2, null));
    }

    @Test
    void truncatedFieldLineFails() {
        QpackDecoder decoder = appendixB();
        // The value of the literal is missing.
        assertThrows(QpackDecodingException.class, () -> decoder.decodeSection(0, hex("02 00 51"), 0, 3, null));
        // The value announces more octets than the field section contains.
        assertThrows(QpackDecodingException.class, () -> decoder.decodeSection(0, hex("02 00 51 05 2f"), 0, 5, null));
    }

    @Test
    void referenceAtOrBeyondRequiredInsertCountFails() {
        QpackDecoder decoder = appendixB();
        // Required Insert Count = 1, Base = 2: the reference resolves to absolute index 1, which the count does not cover.
        byte[] section = hex("02 01 80");
        assertEquals(Http3ErrorCode.QPACK_DECOMPRESSION_FAILED, assertThrows(QpackDecodingException.class, () -> decoder.decodeSection(0, section, 0, section.length, null)).errorCode());
        // A post-base reference to an entry beyond the table fails the same way.
        byte[] beyond = hex("03 81 11 12");
        assertThrows(QpackDecodingException.class, () -> decoder.decodeSection(0, beyond, 0, beyond.length, null));
    }

    @Test
    void referenceToEvictedEntryFails() {
        QpackDecoder decoder = appendixB();
        decoder.receiveEncoderStream(hex("02"), 0, 1);
        decoder.receiveEncoderStream(B5_ENCODER, 0, B5_ENCODER.length);

        // Required Insert Count = 1, Base = 1: the reference resolves to absolute index 0, which was evicted.
        byte[] section = hex("02 00 80");
        assertEquals(Http3ErrorCode.QPACK_DECOMPRESSION_FAILED, assertThrows(QpackDecodingException.class, () -> decoder.decodeSection(0, section, 0, section.length, null)).errorCode());
    }

    @Test
    void staticIndexOutOfRangeFails() {
        QpackDecoder decoder = new QpackDecoder(220, Integer.MAX_VALUE);
        // Indexed Field Line, static table, index 191.
        assertEquals(Http3ErrorCode.QPACK_DECOMPRESSION_FAILED, assertThrows(QpackDecodingException.class, () -> decoder.decode(hex("00 00 ff 80 01"), 0, 5)).errorCode());
    }

    @Test
    void blockedStreamIsDecodedOnceTheInsertsArrive() {
        QpackDecoder decoder = new QpackDecoder(220, Integer.MAX_VALUE);
        decoder.setBlockedStreamsLimit(1);
        byte[] section = hex("02 00 80"); // Required Insert Count = 1, Base = 1, dynamic index 0
        assertNull(decoder.decodeSection(4, section, 0, section.length, null));
        assertEquals(1, decoder.blockedStreamCount());
        assertNull(decoder.takeInstructions());

        // Set Dynamic Table Capacity = 220, then Insert With Name Reference for the awaited entry.
        decoder.receiveEncoderStream(hex("3fbd01 c00f 7777 772e 6578 616d 706c 652e 636f 6d"), 0, 20);
        assertFields(headers(":authority", "www.example.com"), decoder.decodeSection(4, section, 0, section.length, null));
        assertEquals(0, decoder.blockedStreamCount());
        assertArrayEquals(hex("01 84"), decoder.takeInstructions()); // Insert Count Increment (1), Section Acknowledgment
    }

    @Test
    void moreBlockedStreamsThanPromisedIsADecompressionFailure() {
        QpackDecoder decoder = new QpackDecoder(220, Integer.MAX_VALUE);
        decoder.setBlockedStreamsLimit(1);
        byte[] section = hex("02 00 80");
        assertNull(decoder.decodeSection(0, section, 0, section.length, null));
        assertEquals(Http3ErrorCode.QPACK_DECOMPRESSION_FAILED, assertThrows(QpackDecodingException.class, () -> decoder.decodeSection(4, section, 0, section.length, null)).errorCode());
    }

    @Test
    void cancellingAStreamFreesItsBlockingBudget() {
        QpackDecoder decoder = new QpackDecoder(220, Integer.MAX_VALUE);
        decoder.setBlockedStreamsLimit(1);
        byte[] section = hex("02 00 80");
        assertNull(decoder.decodeSection(4, section, 0, section.length, null));

        decoder.cancelStream(4);
        assertEquals(0, decoder.blockedStreamCount());
        assertArrayEquals(hex("44"), decoder.takeInstructions()); // Stream Cancellation (stream 4)
        assertNull(decoder.decodeSection(8, section, 0, section.length, null));
    }

    @Test
    void sectionWithoutAStreamCannotWaitForInserts() {
        QpackDecoder decoder = new QpackDecoder(220, Integer.MAX_VALUE);
        assertThrows(QpackDecodingException.class, () -> decoder.decode(hex("02 00 80"), 0, 3));
    }

    @Test
    void encoderInstructionsAreValidated() {
        // A capacity above SETTINGS_QPACK_MAX_TABLE_CAPACITY.
        QpackDecoder decoder = new QpackDecoder(220, Integer.MAX_VALUE);
        assertEquals(Http3ErrorCode.QPACK_ENCODER_STREAM_ERROR, assertThrows(QpackEncoderStreamException.class, () -> decoder.receiveEncoderStream(hex("3fbe 01"), 0, 3)).errorCode());

        // Any instruction at all while the maximum table capacity is zero.
        QpackDecoder empty = new QpackDecoder(0, Integer.MAX_VALUE);
        assertThrows(QpackEncoderStreamException.class, () -> empty.receiveEncoderStream(hex("c0 00"), 0, 2));
        assertThrows(QpackEncoderStreamException.class, () -> empty.receiveEncoderStream(hex("3f 00"), 0, 2));

        // An entry that does not fit into the whole table.
        QpackDecoder small = new QpackDecoder(64, Integer.MAX_VALUE);
        byte[] large = hex("c128 " + "61".repeat(40));
        assertThrows(QpackEncoderStreamException.class, () -> small.receiveEncoderStream(large, 0, large.length));

        // A static table index that does not exist.
        assertThrows(QpackEncoderStreamException.class, () -> decoder.receiveEncoderStream(hex("ff80 01"), 0, 3));
        // A relative index beyond the entries the table holds.
        assertThrows(QpackEncoderStreamException.class, () -> decoder.receiveEncoderStream(hex("80 00"), 0, 2));
    }

    @Test
    void reducingTheCapacityEvictsTheOldestEntries() {
        QpackDecoder decoder = new QpackDecoder(220, Integer.MAX_VALUE);
        decoder.receiveEncoderStream(B2_ENCODER, 0, B2_ENCODER.length);
        assertEquals(2, decoder.dynamicTable().length());

        decoder.receiveEncoderStream(hex("3f45"), 0, 2); // Set Dynamic Table Capacity = 100
        assertEquals(100, decoder.dynamicTable().maxSize());
        assertEquals(1, decoder.dynamicTable().length());
        assertEquals(1, decoder.dynamicTable().droppedCount());
        assertEquals("/sample/path", decoder.dynamicTable().get(1).value());
    }

    @Test
    void encoderInstructionsMayArriveOneOctetAtATime() {
        QpackDecoder decoder = new QpackDecoder(220, Integer.MAX_VALUE);
        byte[] all = new byte[B2_ENCODER.length + B3_ENCODER.length + 1 + B5_ENCODER.length];
        System.arraycopy(B2_ENCODER, 0, all, 0, B2_ENCODER.length);
        System.arraycopy(B3_ENCODER, 0, all, B2_ENCODER.length, B3_ENCODER.length);
        all[B2_ENCODER.length + B3_ENCODER.length] = 0x02;
        System.arraycopy(B5_ENCODER, 0, all, B2_ENCODER.length + B3_ENCODER.length + 1, B5_ENCODER.length);

        for (int i = 0; i < all.length; i++) {
            decoder.receiveEncoderStream(all, i, 1);
        }
        assertEquals(5, decoder.dynamicTable().insertCount());
        assertEquals(1, decoder.dynamicTable().droppedCount());
        // Each insertion is reported as soon as it has been processed.
        assertArrayEquals(hex("01 01 01 01 01"), decoder.takeInstructions());
    }

    @Test
    void sinkSeesEveryFieldLineRepresentation() {
        QpackDecoder decoder = appendixB();
        decoder.takeInstructions();
        RecordingSink sink = new RecordingSink();

        // Required Insert Count = 3, Sign = 1, Delta Base = 0: Base = 2.
        byte[] section = hex("04 80"//
                + " 10" // post-base index 0: absolute 2
                + " 00 05 6f74 6865 72" // post-base name reference 0, value "other"
                + " 41 03 616263" // dynamic name reference 1 (absolute 0), value "abc"
                + " 52 01 30" // static name reference 2 (age), value "0"
                + " 26 782d 7465 7374 03 616263" // literal name "x-test", value "abc"
                + " 80" // dynamic index 0 (absolute 1)
                + " 81" // dynamic index 1 (absolute 0)
                + " d1"); // static index 17
        HttpHeaders decoded = decoder.decodeSection(0, section, 0, section.length, sink);

        assertEquals(List.of("custom-key=custom-value n=false t=false",//
                "custom-key=other n=false t=false",//
                ":authority=abc n=false t=false",//
                "age=0 n=false t=true",//
                "x-test=abc n=false t=false",//
                ":path=/sample/path n=false t=false",//
                ":authority=www.example.com n=false t=false",//
                ":method=GET n=false t=true"), sink.seen);
        assertFields(headers("custom-key", "custom-value", "custom-key", "other", ":authority", "abc", "age", "0", "x-test", "abc", ":path", "/sample/path", ":authority", "www.example.com", ":method", "GET"), decoded);
    }

    @Test
    void sinkSeesTheNeverIndexedBit() {
        QpackDecoder decoder = appendixB();
        decoder.takeInstructions();
        RecordingSink sink = new RecordingSink();

        byte[] section = hex("04 80"//
                + " 08 05 6f74 6865 72" // post-base name reference 0 with N = 1
                + " 72 01 30" // static name reference 2 with N = 1
                + " 36 782d 7465 7374 03 616263"); // literal name with N = 1
        decoder.decodeSection(0, section, 0, section.length, sink);

        assertEquals(List.of("custom-key=other n=true t=false",//
                "age=0 n=true t=true",//
                "x-test=abc n=true t=false"), sink.seen);
    }

    @Test
    void huffmanCodedLiteralsAreDecoded() {
        QpackDecoder decoder = new QpackDecoder(220, Integer.MAX_VALUE);
        // RFC 7541 Section C.4.1: :authority = www.example.com, with the Huffman coded value.
        byte[] section = hex("00 00 50 8c f1e3 c2e5 f23a 6ba0 ab90 f4ff"//
                + " 2f 01 25a8 49e9 5ba9 7d7f 89 25a8 49e9 5bb8 e8b4 bf");
        assertFields(headers(":authority", "www.example.com", "custom-key", "custom-value"), decoder.decode(section, 0, section.length));
    }

    @Test
    void sinkMayDropAField() {
        QpackDecoder decoder = appendixB();
        byte[] section = hex("02 00 80 51 06 2f 78 78 78 78 78"); // :authority = www.example.com, then :path = /xxxxx
        HttpHeaders decoded = decoder.decodeSection(4, section, 0, section.length, (name, value, sensitive, staticName) -> !value.equals("/xxxxx"));
        assertFields(headers(":authority", "www.example.com"), decoded);
    }

    @Test
    void sinkFailureStillConsumesAndAcknowledgesTheSection() {
        QpackDecoder decoder = appendixB();
        byte[] section = hex("02 00 80 51 06 2f 78 78 78 78 78");
        QpackDecoder.FieldSink sink = (name, value, sensitive, staticName) -> {
            throw new IllegalStateException("rejected " + name);
        };
        IllegalStateException failure = assertThrows(IllegalStateException.class, () -> decoder.decodeSection(4, section, 0, section.length, sink));
        assertEquals("rejected :authority", failure.getMessage());
        // The compression state was consumed for the whole field section, so the decoder acknowledges it.
        assertArrayEquals(hex("84"), decoder.takeInstructions());
    }

    @Test
    void sinkFinishMayRejectTheSection() {
        QpackDecoder decoder = appendixB();
        byte[] section = hex("02 00 80");
        QpackDecoder.FieldSink sink = new QpackDecoder.FieldSink() {
            @Override
            public boolean field(String name, String value, boolean sensitive, boolean staticName) {
                return true;
            }

            @Override
            public void finish() {
                throw new IllegalStateException("rejected at the end");
            }
        };
        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        assertThrows(IllegalStateException.class, //
                () -> decoder.decodeSection(4, section, 0, section.length, sink, () -> headers));
        assertEquals(0, headers.headerSize(), "the rejected header block was released");
        assertArrayEquals(hex("84"), decoder.takeInstructions());
    }

    @Test
    void fieldSectionLargerThanTheLimitIsRejected() {
        QpackDecoder decoder = new QpackDecoder(220, 64);
        // Forty octets of name plus forty of value plus the thirty-two of overhead make 112 octets.
        byte[] section = hex("00 00 27 21 " + "6e".repeat(40) + " 28 " + "76".repeat(40));
        HttpHeaderTooLargeException failure = assertThrows(HttpHeaderTooLargeException.class, () -> decoder.decode(section, 0, section.length));
        assertEquals(64, failure.limit());
        assertEquals(112, failure.actual());
    }

    @Test
    void entrySizeCountsNameValueAndThirtyTwoOctetsOfOverhead() {
        assertEquals(32, QpackDynamicTable.entrySize("", ""));
        assertEquals(57, QpackDynamicTable.entrySize(":authority", "www.example.com"));
        assertEquals(49, QpackDynamicTable.entrySize(":path", "/sample/path"));
    }
}
