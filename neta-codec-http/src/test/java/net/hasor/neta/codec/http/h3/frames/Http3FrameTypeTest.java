/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3.frames;
import net.hasor.neta.codec.http.h3.Http3CodecTestSupport;
import net.hasor.neta.codec.http.h3.Http3FrameType;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http3FrameTypeTest extends Http3CodecTestSupport {
    @Test
    public void testHttp3FrameTypeNames() {
        assertEquals("DATA", Http3FrameType.name(0x00));
        assertEquals("HEADERS", Http3FrameType.name(0x01));
        assertEquals("CANCEL_PUSH", Http3FrameType.name(0x03));
        assertEquals("SETTINGS", Http3FrameType.name(0x04));
        assertEquals("PUSH_PROMISE", Http3FrameType.name(0x05));
        assertEquals("GOAWAY", Http3FrameType.name(0x07));
        assertEquals("MAX_PUSH_ID", Http3FrameType.name(0x0d));
        assertTrue(Http3FrameType.name(0xFF).contains("UNKNOWN"));
    }

    @Test
    public void testHttp3FrameTypeReserved() {
        // Reserved types: 0x1f * N + 0x21
        assertTrue(Http3FrameType.isReserved(0x21));   // N=0
        assertTrue(Http3FrameType.isReserved(0x40));   // N=1
        assertTrue(Http3FrameType.isReserved(0x5F));   // N=2
        assertFalse(Http3FrameType.isReserved(0x00));  // DATA
        assertFalse(Http3FrameType.isReserved(0x01));  // HEADERS
        assertFalse(Http3FrameType.isReserved(0x04));  // SETTINGS

        // Reserved frame names
        assertTrue(Http3FrameType.name(0x21).contains("RESERVED"));
    }
}
