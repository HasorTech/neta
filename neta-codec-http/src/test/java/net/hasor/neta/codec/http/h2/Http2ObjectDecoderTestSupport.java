/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.codec.http.HttpHeaders;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import static org.junit.jupiter.api.Assertions.assertEquals;

abstract class Http2ObjectDecoderTestSupport extends AbstractHttp2Test {
    private final List<HttpHeaders> receivedHeaders = new ArrayList<>();

    private long activeAllocations;

    private long activeBytes;

    @BeforeEach
    public void captureAllocations() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        this.activeAllocations = metric.totalActiveAllocations();
        this.activeBytes = metric.totalActiveBytes();
    }

    @Override
    protected <T> List<T> receiveAndIntBound(VirtualPipe pipe, Object... messages) {
        List<T> received = super.receiveAndIntBound(pipe, messages);
        for (T item : received) {
            if (item instanceof HttpHeaders) {
                this.receivedHeaders.add((HttpHeaders) item);
            }
        }

        return received;
    }

    @AfterEach
    public void verifyReleasedMessages() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        assertEquals(this.activeAllocations, metric.totalActiveAllocations());
        assertEquals(this.activeBytes, metric.totalActiveBytes());
        for (HttpHeaders headers : this.receivedHeaders) {
            assertEquals(0, headers.headerSize(), "test consumer must release decoded headers");
        }
    }
}
