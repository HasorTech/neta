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

public class Http2SettingsValuesTest {
    @Test
    public void testHttp2SettingsDefaults() {
        Http2Settings settings = new Http2Settings();
        assertEquals(4096L, settings.headerTableSize());
        assertEquals(65535, settings.initialWindowSize());
        assertEquals(16384, settings.maxFrameSize());
    }

    @Test
    public void testHttp2SettingsCustomValues() {
        Http2Settings settings = new Http2Settings();
        settings.headerTableSize(8192);
        settings.initialWindowSize(131072);
        settings.maxFrameSize(32768);

        assertEquals(8192L, settings.headerTableSize());
        assertEquals(131072, settings.initialWindowSize());
        assertEquals(32768, settings.maxFrameSize());
    }

    @Test
    public void testHttp2SettingsMaxConcurrentStreams() {
        Http2Settings settings = new Http2Settings();
        settings.maxConcurrentStreams(256);
        assertEquals(256L, settings.maxConcurrentStreams());
    }
}
