/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.Arrays;
import net.hasor.neta.codec.http.HttpHeaders;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2CompressionCleanupTest {
    private static final String VALUE = "value-".repeat(500);

    @Test
    public void encoderTerminationDetachesWorkArrayAndIndexedFields() {
        HpackEncoder encoder = new HpackEncoder(4096);
        encoder.beginEncode();
        encoder.encodeHeaderDirect("x-retained", VALUE, false);
        byte[] delivered = Arrays.copyOf(encoder.encodedBuffer(), encoder.encodedLength());
        assertTrue(encoder.encodedBuffer().length >= encoder.encodedLength());
        encoder.beginEncode();
        encoder.encodeHeaderDirect("x-retained", VALUE, false);
        assertEquals(1, encoder.encodedLength(), "warm encoder uses the dynamic index");

        encoder.release();
        encoder.release();
        assertEquals(0, encoder.encodedBuffer().length);
        assertEquals(0, encoder.encodedLength());
        encoder.beginEncode();
        encoder.encodeHeaderDirect("x-retained", VALUE, false);
        assertArrayEquals(delivered, Arrays.copyOf(encoder.encodedBuffer(), encoder.encodedLength()));
        encoder.release();
    }

    @Test
    public void connectionEncoderCleanupKeepsDeliveredBytesIndependent() {
        Http2EncoderContent connection = new Http2EncoderContent(false);
        try {
            connection.beginHeaderEncode();
            connection.encodeHeader("x-retained", VALUE, false);
            byte[] delivered = connection.finishHeaderEncode();
            connection.release();
            connection.release();
            assertEquals(0, connection.finishHeaderEncode().length);

            HttpHeaders decoded = new HpackDecoder(4096, 8192).decode(delivered, 0, delivered.length);
            try {
                assertEquals(VALUE, decoded.getString("x-retained"), "already emitted fields remain independent of cleanup");
            } finally {
                decoded.release();
            }
        } finally {
            connection.release();
        }
    }

    @Test
    public void decoderTerminationDropsDictionaryWithoutClearingDeliveredFields() {
        Http2DecoderContent connection = new Http2DecoderContent(true, null);
        HpackEncoder peer = new HpackEncoder(4096);
        peer.beginEncode();
        peer.encodeHeaderDirect("x-retained", VALUE, false);
        HttpHeaders delivered = connection.decodeHeaders(peer.encodedBuffer(), 0, peer.encodedLength());
        try {
            peer.beginEncode();
            peer.encodeHeaderDirect("x-retained", VALUE, false);
            assertEquals(1, peer.encodedLength());
            byte[] indexed = Arrays.copyOf(peer.encodedBuffer(), peer.encodedLength());
            HttpHeaders decoded = connection.decodeHeaders(indexed, 0, indexed.length);
            try {
                assertEquals(VALUE, decoded.getString("x-retained"));
            } finally {
                decoded.release();
            }

            connection.releaseAll();
            connection.releaseAll();

            assertEquals(VALUE, delivered.getString("x-retained"));
            assertThrows(HpackDecodingException.class, () -> connection.decodeHeaders(indexed, 0, indexed.length));
        } finally {
            delivered.release();
            connection.releaseAll();
            peer.release();
        }
    }

    @Test
    public void streamRetirementKeepsTheConnectionDictionaryUsable() {
        Http2DecoderContent connection = new Http2DecoderContent(true, null);
        Http2EncoderContent encoder = new Http2EncoderContent(false);

        try {
            encoder.beginHeaderEncode();
            encoder.encodeHeader("x-retained", VALUE, false);
            byte[] first = encoder.finishHeaderEncode();
            HttpHeaders decoded = connection.decodeHeaders(first, 0, first.length);
            decoded.release();
            connection.getOrCreateStream(1).state(Http2StreamState.OPEN);
            connection.closeStream(1);
            encoder.beginHeaderEncode();
            encoder.encodeHeader("x-retained", VALUE, false);
            byte[] indexed = encoder.finishHeaderEncode();
            assertEquals(1, indexed.length, "the following field uses the shared dictionary");
            decoded = connection.decodeHeaders(indexed, 0, indexed.length);
            try {
                assertEquals(VALUE, decoded.getString("x-retained"));
            } finally {
                decoded.release();
            }
        } finally {
            connection.releaseAll();
            encoder.release();
        }
    }

}
