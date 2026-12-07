/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class Http2ProtocolConstantsTest {
    @Test
    public void testHttp2StreamStates() {
        Http2StreamState[] states = Http2StreamState.values();
        assertEquals(7, states.length);
        assertEquals(Http2StreamState.IDLE, Http2StreamState.valueOf("IDLE"));
        assertEquals(Http2StreamState.OPEN, Http2StreamState.valueOf("OPEN"));
        assertEquals(Http2StreamState.CLOSED, Http2StreamState.valueOf("CLOSED"));
        assertEquals(Http2StreamState.HALF_CLOSED_LOCAL, Http2StreamState.valueOf("HALF_CLOSED_LOCAL"));
        assertEquals(Http2StreamState.HALF_CLOSED_REMOTE, Http2StreamState.valueOf("HALF_CLOSED_REMOTE"));
    }

    @Test
    public void testHttp2ErrorCodeValues() {
        assertEquals(0x00L, Http2ErrorCode.NO_ERROR);
        assertEquals(0x01L, Http2ErrorCode.PROTOCOL_ERROR);
        assertEquals(0x02L, Http2ErrorCode.INTERNAL_ERROR);
        assertEquals(0x03L, Http2ErrorCode.FLOW_CONTROL_ERROR);
        assertEquals(0x06L, Http2ErrorCode.FRAME_SIZE_ERROR);
        assertEquals(0x08L, Http2ErrorCode.CANCEL);
        assertEquals(0x09L, Http2ErrorCode.COMPRESSION_ERROR);
        assertEquals(0x0dL, Http2ErrorCode.HTTP_1_1_REQUIRED);
    }
}
