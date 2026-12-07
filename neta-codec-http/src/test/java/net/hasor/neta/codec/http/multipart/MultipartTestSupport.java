/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.multipart;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import static org.junit.jupiter.api.Assertions.assertEquals;

abstract class MultipartTestSupport {
    private long activeAllocations;

    private long activeBytes;

    @BeforeEach
    public void captureAllocations() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        this.activeAllocations = metric.totalActiveAllocations();
        this.activeBytes = metric.totalActiveBytes();
    }

    @AfterEach
    public void verifyReleasedBuffers() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        assertEquals(this.activeAllocations, metric.totalActiveAllocations(), "test-owned buffers must be released");
        assertEquals(this.activeBytes, metric.totalActiveBytes());
    }

    /** Reads all readable bytes from a ByteBuf as a UTF-8 string. */
    static String toString(ByteBuf buf) {
        return buf.readString(buf.readableBytes(), StandardCharsets.UTF_8);
    }

    static ByteBuf toBuf(byte[] data) {
        ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(data.length, Integer.MAX_VALUE);
        buf.writeBytes(data, 0, data.length);
        buf.markWriter();
        return buf;
    }

    static ByteBuf toBuf(String text) {
        return toBuf(text.getBytes(StandardCharsets.UTF_8));
    }
}
