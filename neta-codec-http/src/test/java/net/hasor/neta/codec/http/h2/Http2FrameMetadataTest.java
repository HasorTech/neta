/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2FrameMetadataTest {
    @Test
    public void testHttp2FrameTypeNames() {
        assertEquals("DATA", Http2FrameType.name(0x00));
        assertEquals("HEADERS", Http2FrameType.name(0x01));
        assertEquals("PRIORITY", Http2FrameType.name(0x02));
        assertEquals("RST_STREAM", Http2FrameType.name(0x03));
        assertEquals("SETTINGS", Http2FrameType.name(0x04));
        assertEquals("PUSH_PROMISE", Http2FrameType.name(0x05));
        assertEquals("PING", Http2FrameType.name(0x06));
        assertEquals("GOAWAY", Http2FrameType.name(0x07));
        assertEquals("WINDOW_UPDATE", Http2FrameType.name(0x08));
        assertEquals("CONTINUATION", Http2FrameType.name(0x09));
        assertEquals("PREFACE", Http2FrameType.name(Http2FrameType.PREFACE));
        assertEquals("UNKNOWN(0xff)", Http2FrameType.name(0xFF));
    }

    @Test
    public void testHttp2Flags() {
        assertTrue(Http2Flags.endStream(Http2Flags.END_STREAM));
        assertFalse(Http2Flags.endStream(Http2Flags.NONE));
        assertTrue(Http2Flags.endHeaders(Http2Flags.END_HEADERS));
        assertTrue(Http2Flags.padded(Http2Flags.PADDED));
        assertTrue(Http2Flags.priority(Http2Flags.PRIORITY));
        assertTrue(Http2Flags.ack(Http2Flags.ACK));

        int combined = Http2Flags.END_STREAM | Http2Flags.END_HEADERS;
        assertTrue(Http2Flags.endStream(combined));
        assertTrue(Http2Flags.endHeaders(combined));
        assertFalse(Http2Flags.padded(combined));
    }
}
