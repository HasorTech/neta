/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import static org.junit.jupiter.api.Assertions.assertEquals;

abstract class WebSocketFrameDecoderTestSupport extends AbstractWebSocketTest {
    private long activeAllocations;

    @BeforeEach
    public void captureAllocations() {
        this.activeAllocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
    }

    @AfterEach
    public void verifyReleasedAllocations() {
        assertEquals(this.activeAllocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "test-owned protocol outputs must be released");
    }
}
