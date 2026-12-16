/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.HexFormat;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpHeaderTooLargeException;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class HpackConformanceTest {
    @Test
    public void tableUpdatesMustPrecedeAllHeaderRepresentations() {
        for (String field : new String[] { "82", "4001610162", "0001610162", "1001610162" }) {
            HpackDecoder decoder = new HpackDecoder(4096, 8192);
            assertThrows(HpackDecodingException.class, () -> decode(decoder, field + "20"));
        }
    }

    @Test
    public void tableUpdateCannotExceedTheAdvertisedLimit() {
        HpackDecoder decoder = new HpackDecoder(4096, 8192);
        decode(decoder, "203fe11f82").release();
        assertThrows(HpackDecodingException.class, () -> decode(decoder, "3fe21f82"));
    }

    @Test
    public void dynamicTableEvictsWithoutWrappingItsByteSize() {
        HpackDynamicTable table = new HpackDynamicTable(Integer.MAX_VALUE);
        HpackHeaderField repeated = new HpackHeaderField("x", "a".repeat((1 << 20) - 33));
        int entriesAtCapacity = Integer.MAX_VALUE / repeated.size();

        // Reuse one field to exercise the accounting boundary without allocating a huge table payload.
        for (int i = 0; i <= entriesAtCapacity; i++) {
            table.add(repeated);
        }

        assertEquals(entriesAtCapacity, table.length());
        assertEquals(entriesAtCapacity * repeated.size(), table.size());
    }

    @Test
    public void wrappedTablePreservesIndexOrderAcrossGrowthAndEviction() {
        int entrySize = new HpackHeaderField("x", "10").size();
        HpackDynamicTable table = new HpackDynamicTable(16 * entrySize);

        // 固定长度的字段填满初始数组，再淘汰 5 项，使最老的字段位于数组中间。
        for (int i = 10; i <= 30; i++) {
            table.add(new HpackHeaderField("x", Integer.toString(i)));
        }
        table.setMaxSize(17 * entrySize);
        table.add(new HpackHeaderField("x", "31"));
        assertEquals(17, table.length());
        for (int i = 0; i < table.length(); i++) {
            assertEquals(Integer.toString(31 - i), table.get(i).value());
        }

        // 扩容后的再次淘汰仍从最老的字段开始。
        table.setMaxSize(2 * entrySize);
        assertEquals(2, table.length());
        assertEquals("31", table.get(0).value());
        assertEquals("30", table.get(1).value());
    }

    @Test
    public void headerListSizeIncludesPerFieldOverhead() {
        assertThrows(HttpHeaderTooLargeException.class, () -> decode(new HpackDecoder(4096, 41), "82"));
        decode(new HpackDecoder(4096, 42), "82").release();

        // A one-byte name and a one-byte value consume 34 bytes of header-list budget.
        for (String field : new String[] { "4001610162", "0001610162", "1001610162" }) {
            assertThrows(HttpHeaderTooLargeException.class, () -> decode(new HpackDecoder(4096, 33), field));
            decode(new HpackDecoder(4096, 34), field).release();
        }

        assertThrows(HttpHeaderTooLargeException.class, () -> decode(new HpackDecoder(4096, 83), "8282"));
    }

    @Test
    public void remoteSettingsMustNotChangeTheInboundTable() {
        Http2DecoderContent state = new Http2DecoderContent(true, new Http2Settings());
        byte[] literal = HexFormat.of().parseHex("4001610162");
        state.decodeHeaders(literal, 0, literal.length).release();

        // The peer setting controls what we can encode. The inbound index is already established.
        state.applyRemoteSetting(Http2Settings.SETTINGS_HEADER_TABLE_SIZE, 0);
        DefaultHttpHeaders indexed = state.decodeHeaders(new byte[] { (byte) 0xbe }, 0, 1);
        try {
            assertEquals("b", indexed.getString("a"));
        } finally {
            indexed.release();
            state.releaseAll();
        }
    }

    @Test
    public void integerBoundariesAreCheckedWithoutWrapping() {
        HpackDecoder decoder = new HpackDecoder(Integer.MAX_VALUE, 8192);
        byte[] maximum = tableUpdate(Integer.MAX_VALUE);
        decoder.decode(maximum, 0, maximum.length).release();

        byte[] overflow = tableUpdate((long) Integer.MAX_VALUE + 1);
        assertThrows(HpackDecodingException.class, () -> decoder.decode(overflow, 0, overflow.length));
        assertThrows(HpackDecodingException.class, () -> decode(decoder, "3f80"));
        assertThrows(HpackDecodingException.class, () -> decode(decoder, "3f8080808080808080808000"));
    }

    @Test
    public void invalidStringsAndHuffmanEosAreCompressionErrors() {
        for (String block : new String[] { "00016105", "000261", "00016184ffffffff", "00016181ff", "0001618100" }) {
            assertThrows(HpackDecodingException.class, () -> decode(new HpackDecoder(4096, 8192), block), block);
        }
    }

    @Test
    public void embeddedHuffmanEosCannotBeHiddenByLaterOctets() {
        for (int suffix = 0; suffix < 64; suffix++) {
            byte[] encoded = new byte[4 + suffix];
            Arrays.fill(encoded, 0, 4, (byte) 0xff);
            assertThrows(HpackDecodingException.class, () -> HpackHuffman.decode(encoded, 0, encoded.length), "EOS with " + suffix + " following octets");
        }
    }

    @Test
    public void longHuffmanCodesSurviveDifferentBitAlignments() {
        for (int prefix = 0; prefix < 8; prefix++) {
            StringBuilder value = new StringBuilder("a".repeat(prefix));
            for (int octet = 0; octet < 256; octet++) {
                value.append((char) octet);
            }
            byte[] encoded = HpackHuffman.encode(value.toString());
            assertEquals(value.toString(), HpackHuffman.decode(encoded, 0, encoded.length), "prefix=" + prefix);
        }
    }

    private static DefaultHttpHeaders decode(HpackDecoder decoder, String hex) {
        byte[] wire = HexFormat.of().parseHex(hex);
        return decoder.decode(wire, 0, wire.length);
    }

    private static byte[] tableUpdate(long value) {
        ByteArrayOutputStream encoded = new ByteArrayOutputStream();
        encoded.write(0x3f);
        value -= 31;
        while (value >= 128) {
            encoded.write((int) (value & 127) | 128);
            value >>>= 7;
        }
        encoded.write((int) value);
        return encoded.toByteArray();
    }
}
