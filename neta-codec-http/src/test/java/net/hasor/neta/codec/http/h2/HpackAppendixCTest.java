/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class HpackAppendixCTest {
    private static final HexFormat HEX           = HexFormat.of();
    private static final String    AUTHORITY     = ":authority: www.example.com";
    private static final String    CACHE_CONTROL = "cache-control: private";
    private static final String    LOCATION      = "location: https://www.example.com";
    private static final String    FIRST_DATE    = "date: Mon, 21 Oct 2013 20:13:21 GMT";
    private static final String    LAST_DATE     = "date: Mon, 21 Oct 2013 20:13:22 GMT";
    private static final String    COOKIE        = "set-cookie: foo=ASDJKHQKBZXOQWEOPIUAXQWEOIU; max-age=3600; version=1";

    @Test
    void tableSizeUpdatesUseTheFiveBitIntegerExamples() {
        HpackDecoder decoder = new HpackDecoder(4096, 8192);
        decoder.setMaxHeaderTableSize(10);
        assertBlock(decoder, "2a");

        HpackDecoder larger = new HpackDecoder(4096, 8192);
        larger.setMaxHeaderTableSize(1337);
        assertBlock(larger, "3f9a0a");

        DefaultHttpHeaders empty = new DefaultHttpHeaders();
        try {
            assertArrayEquals(HEX.parseHex("2a"), new HpackEncoder(10).encode(empty));
            assertArrayEquals(HEX.parseHex("3f9a0a"), new HpackEncoder(1337).encode(empty));
        } finally {
            empty.release();
        }
    }

    @Test
    void fieldRepresentationsPreserveIndexingAndSensitivity() {
        HpackDecoder incremental = new HpackDecoder(4096, 8192);
        assertBlock(incremental, "400a637573746f6d2d6b65790d637573746f6d2d686561646572", "custom-key: custom-header");
        assertTable(incremental, "custom-key: custom-header");
        assertTableEndsAt(incremental, 1);

        HpackDecoder withoutIndexing = new HpackDecoder(4096, 8192);
        assertBlock(withoutIndexing, "040c2f73616d706c652f70617468", ":path: /sample/path");
        assertTableEndsAt(withoutIndexing, 0);

        HpackDecoder neverIndexed = new HpackDecoder(4096, 8192);
        byte[] sensitive = HEX.parseHex("100870617373776f726406736563726574");
        DefaultHttpHeaders decoded = neverIndexed.decode(sensitive, 0, sensitive.length);
        try {
            List<Boolean> flags = new ArrayList<>();
            decoded.forEachHeader((name, value, flag) -> flags.add(flag));
            assertEquals(List.of(true), flags);
            assertEquals("secret", decoded.getString("password"));
            assertEquals(0x10, new HpackEncoder(4096).encode(decoded)[0] & 0xf0);
        } finally {
            decoded.release();
        }
        assertTableEndsAt(neverIndexed, 0);

        HpackDecoder indexed = new HpackDecoder(4096, 8192);
        assertBlock(indexed, "82", ":method: GET");
        assertTableEndsAt(indexed, 0);
    }

    @Test
    void duplicateDynamicEntriesAndFieldOrderArePreserved() {
        String literal = "400a637573746f6d2d6b65790d637573746f6d2d686561646572";
        String custom = "custom-key: custom-header";
        HpackDecoder decoder = new HpackDecoder(4096, 8192);
        assertBlock(decoder, literal + "82" + literal, custom, ":method: GET", custom);
        assertTable(decoder, custom, custom);
        assertTableEndsAt(decoder, 2);

        DefaultHttpHeaders headers = new DefaultHttpHeaders();
        try {
            headers.addHeader("x-first", "one").addHeader("x-middle", "two").addHeader("x-first", "three");
            byte[] wire = new HpackEncoder(4096).encode(headers);
            assertBlock(new HpackDecoder(4096, 8192), HEX.formatHex(wire), "x-first: one", "x-middle: two", "x-first: three");
        } finally {
            headers.release();
        }
    }

    @Test
    void indexedRepresentationDoesNotAcceptIndexZero() {
        HpackDecoder decoder = new HpackDecoder(4096, 8192);
        byte[] zeroIndex = { (byte) 0x80 };
        assertThrows(HpackDecodingException.class, () -> decoder.decode(zeroIndex, 0, zeroIndex.length));
    }

    @ParameterizedTest(name = "request Huffman={0}")
    @ValueSource(booleans = { false, true })
    void requestsUseTheSameDynamicTableAcrossThreeBlocks(boolean huffman) {
        // RFC 7541 Appendix C.3 and C.4.
        String first = huffman ? "828684418cf1e3c2e5f23a6ba0ab90f4ff" : "828684410f7777772e6578616d706c652e636f6d";
        String second = huffman ? "828684be5886a8eb10649cbf" : "828684be58086e6f2d6361636865";
        String third = huffman ? "828785bf408825a849e95ba97d7f8925a849e95bb8e8b4bf" : "828785bf400a637573746f6d2d6b65790c637573746f6d2d76616c7565";
        HpackDecoder decoder = new HpackDecoder(4096, 8192);

        assertBlock(decoder, first, ":method: GET", ":scheme: http", ":path: /", AUTHORITY);
        assertTable(decoder, AUTHORITY);
        assertBlock(decoder, second, ":method: GET", ":scheme: http", ":path: /", AUTHORITY, "cache-control: no-cache");
        assertTable(decoder, "cache-control: no-cache", AUTHORITY);
        assertBlock(decoder, third, ":method: GET", ":scheme: https", ":path: /index.html", AUTHORITY, "custom-key: custom-value");
        assertTable(decoder, "custom-key: custom-value", "cache-control: no-cache", AUTHORITY);
        assertTableEndsAt(decoder, 3);
    }

    @ParameterizedTest(name = "response Huffman={0}")
    @ValueSource(booleans = { false, true })
    void responsesEvictOldEntriesAtTheAppendixCapacity(boolean huffman) {
        // RFC 7541 Appendix C.5 and C.6 use a dynamic table capacity of 256 octets.
        String first = huffman ? "488264025885aec3771a4b6196d07abe941054d444a8200595040b8166e082a62d1bff6e919d29ad171863c78f0b97c8e9ae82ae43d3" : "4803333032580770726976617465611d4d6f6e2c203231204f637420323031332032303a31333a323120474d546e1768747470733a2f2f7777772e6578616d706c652e636f6d";
        String second = huffman ? "4883640effc1c0bf" : "4803333037c1c0bf";
        String third = huffman ? "88c16196d07abe941054d444a8200595040b8166e084a62d1bffc05a839bd9ab77ad94e7821dd7f2e6c7b335dfdfcd5b3960d5af27087f3672c1ab270fb5291f9587316065c003ed4ee5b1063d5007" : "88c1611d4d6f6e2c203231204f637420323031332032303a31333a323220474d54c05a04677a69707738666f6f3d4153444a4b48514b425a584f5157454f50495541585157454f49553b206d61782d6167653d333630303b2076657273696f6e3d31";
        HpackDecoder decoder = new HpackDecoder(256, 8192);

        assertBlock(decoder, first, ":status: 302", CACHE_CONTROL, FIRST_DATE, LOCATION);
        assertTable(decoder, LOCATION, FIRST_DATE, CACHE_CONTROL, ":status: 302");
        assertBlock(decoder, second, ":status: 307", CACHE_CONTROL, FIRST_DATE, LOCATION);
        assertTable(decoder, ":status: 307", LOCATION, FIRST_DATE, CACHE_CONTROL);
        assertBlock(decoder, third, ":status: 200", CACHE_CONTROL, LAST_DATE, LOCATION, "content-encoding: gzip", COOKIE);
        assertTable(decoder, COOKIE, "content-encoding: gzip", LAST_DATE);
        assertTableEndsAt(decoder, 3);
    }

    private static void assertBlock(HpackDecoder decoder, String wire, String... expected) {
        byte[] bytes = HEX.parseHex(wire);
        DefaultHttpHeaders headers = decoder.decode(bytes, 0, bytes.length);
        try {
            List<String> values = new ArrayList<>();
            headers.forEachHeader((name, value, sensitive) -> values.add(name + ": " + value));
            assertEquals(List.of(expected), values);
        } finally {
            headers.release();
        }
    }

    private static void assertTable(HpackDecoder decoder, String... expected) {
        int index = HpackStaticTable.LENGTH + 1;
        for (String element : expected) {
            assertBlock(decoder, HEX.toHexDigits((byte) (0x80 | index)), element);
            index++;
        }
    }

    private static void assertTableEndsAt(HpackDecoder decoder, int size) {
        int index = HpackStaticTable.LENGTH + 1 + size;
        byte[] pastEnd = { (byte) (0x80 | index) };
        assertThrows(HpackDecodingException.class, () -> decoder.decode(pastEnd, 0, pastEnd.length));
    }
}
