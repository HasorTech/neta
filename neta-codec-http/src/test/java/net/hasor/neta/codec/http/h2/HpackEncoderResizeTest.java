/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.Arrays;
import java.util.Collection;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

@ParameterizedClass(name = "api={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class HpackEncoderResizeTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "array" }, new Object[] { "buffer" }, new Object[] { "direct" });
    }

    private final String api;

    public HpackEncoderResizeTest(String api) {
        this.api = api;
    }

    @Test
    public void resizeSignalsMinimumAndFinalCapacityBeforeTheNextFields() {
        HpackEncoder encoder = new HpackEncoder(4096);
        HpackDecoder decoder = new HpackDecoder(4096, 8192);
        decodeAndCheck(decoder, encode(encoder));

        // Several size changes can accumulate before the next block is emitted.
        encoder.setMaxHeaderTableSize(128);
        encoder.setMaxHeaderTableSize(0);
        encoder.setMaxHeaderTableSize(256);

        byte[] block = encode(encoder);
        assertEquals(0x20, block[0] & 0xff);
        assertEquals(0x3f, block[1] & 0xff);
        assertEquals(0xe1, block[2] & 0xff);
        assertEquals(1, block[3] & 0xff);
        decodeAndCheck(decoder, block);
        byte[] next = encode(encoder);
        assertNotEquals(0x20, next[0] & 0xe0);
        decodeAndCheck(decoder, next);
    }

    @Test
    public void nonDefaultInitialCapacityIsSignalledOnce() {
        HpackEncoder encoder = new HpackEncoder(0);
        byte[] first = encode(encoder);
        assertEquals(0x20, first[0] & 0xff);
        byte[] second = encode(encoder);
        assertNotEquals(0x20, second[0] & 0xe0);
        HpackDecoder decoder = new HpackDecoder(4096, 8192);
        decodeAndCheck(decoder, first);
        decodeAndCheck(decoder, second);
    }

    private byte[] encode(HpackEncoder encoder) {
        HttpHeaders fields = new DefaultHttpHeaders().addHeader("x-repeat", "retained-value");
        try {
            if (StringUtils.equals("array", this.api)) {
                return encoder.encode(fields);
            }

            if (StringUtils.equals("buffer", this.api)) {
                ByteBuf result = ByteBufAllocator.DEFAULT.buffer(1024);
                try {
                    int length = encoder.encodeTo(fields, result);
                    result.markWriter();
                    byte[] copy = new byte[length];
                    result.getBytes(0, copy);
                    return copy;
                } finally {
                    result.release();
                }
            }
            encoder.beginEncode();
            encoder.encodeHeaderDirect("x-repeat", "retained-value");
            return Arrays.copyOf(encoder.encodedBuffer(), encoder.encodedLength());
        } finally {
            fields.release();
        }
    }

    private static void decodeAndCheck(HpackDecoder decoder, byte[] block) {
        HttpHeaders fields = decoder.decode(block, 0, block.length);
        try {
            assertEquals("retained-value", fields.getString("x-repeat"));
        } finally {
            fields.release();
        }
    }
}
