/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.frame;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.NetManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import static org.junit.jupiter.api.Assertions.assertEquals;

abstract class LimitFrameTestSupport {
    NetManager neta;
    private final List<ByteBuf> delivered = new ArrayList<>();
    private       long          activeAllocations;
    private       long          activeBytes;

    @BeforeEach
    public void captureResources() {
        this.activeAllocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        this.activeBytes = ByteBufAllocator.DEFAULT.metric().totalActiveBytes();
        this.neta = new NetManager();
    }

    @AfterEach
    public void verifyResources() throws Exception {
        try {
            this.neta.shutdown();
        } finally {
            for (ByteBuf frame : this.delivered)
                frame.release();
            this.delivered.clear();
        }
        assertEquals(this.activeAllocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations(), "frame test retained buffers");
        assertEquals(this.activeBytes, ByteBufAllocator.DEFAULT.metric().totalActiveBytes(), "frame test retained bytes");
    }

    final void receive(Queue<ByteBuf> output, Object value) {
        ByteBuf frame = (ByteBuf) value;
        this.delivered.add(frame);
        output.offer(frame);
    }

    // Constructor validation tests

    // Exact size tests

    // Single byte frame tests

    // min equals max with non-divisible data
}
