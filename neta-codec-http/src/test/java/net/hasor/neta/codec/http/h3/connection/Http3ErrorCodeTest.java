/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3.connection;
import net.hasor.neta.codec.http.h3.Http3CodecTestSupport;
import net.hasor.neta.codec.http.h3.Http3ErrorCode;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Http3ErrorCodeTest extends Http3CodecTestSupport {
    @Test
    public void testHttp3ErrorCodeValues() {
        assertEquals(0x0100L, Http3ErrorCode.H3_NO_ERROR);
        assertEquals(0x0101L, Http3ErrorCode.H3_GENERAL_PROTOCOL_ERROR);
        assertEquals(0x0102L, Http3ErrorCode.H3_INTERNAL_ERROR);
        assertEquals(0x0103L, Http3ErrorCode.H3_STREAM_CREATION_ERROR);
        assertEquals(0x0104L, Http3ErrorCode.H3_CLOSED_CRITICAL_STREAM);
        assertEquals(0x0105L, Http3ErrorCode.H3_FRAME_UNEXPECTED);
        assertEquals(0x0106L, Http3ErrorCode.H3_FRAME_ERROR);
        assertEquals(0x0107L, Http3ErrorCode.H3_EXCESSIVE_LOAD);
        assertEquals(0x0108L, Http3ErrorCode.H3_ID_ERROR);
        assertEquals(0x0109L, Http3ErrorCode.H3_SETTINGS_ERROR);
        assertEquals(0x010aL, Http3ErrorCode.H3_MISSING_SETTINGS);
        assertEquals(0x010bL, Http3ErrorCode.H3_REQUEST_REJECTED);
        assertEquals(0x010cL, Http3ErrorCode.H3_REQUEST_CANCELLED);
        assertEquals(0x010dL, Http3ErrorCode.H3_REQUEST_INCOMPLETE);
        assertEquals(0x010eL, Http3ErrorCode.H3_MESSAGE_ERROR);
        assertEquals(0x010fL, Http3ErrorCode.H3_CONNECT_ERROR);
        assertEquals(0x0110L, Http3ErrorCode.H3_VERSION_FALLBACK);
    }

    @Test
    public void testHttp3ErrorCodeQpack() {
        assertEquals(0x0200L, Http3ErrorCode.QPACK_DECOMPRESSION_FAILED);
        assertEquals(0x0201L, Http3ErrorCode.QPACK_ENCODER_STREAM_ERROR);
        assertEquals(0x0202L, Http3ErrorCode.QPACK_DECODER_STREAM_ERROR);
    }

    @Test
    public void testHttp3ErrorCodeNames() {
        assertEquals("H3_NO_ERROR", Http3ErrorCode.name(0x0100L));
        assertEquals("H3_FRAME_ERROR", Http3ErrorCode.name(0x0106L));
        assertEquals("QPACK_DECOMPRESSION_FAILED", Http3ErrorCode.name(0x0200L));
        assertTrue(Http3ErrorCode.name(0xFFFFL).contains("UNKNOWN"));
    }
}
