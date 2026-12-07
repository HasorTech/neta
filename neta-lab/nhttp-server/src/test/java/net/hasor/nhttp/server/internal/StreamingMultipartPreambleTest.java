/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import com.sun.management.ThreadMXBean;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.codec.http.HttpBadRequestException;
import net.hasor.neta.codec.http.multipart.FileUpload;
import net.hasor.neta.codec.http.multipart.MultipartLimits;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

public class StreamingMultipartPreambleTest {
    private static final String PART = "\r\n--boundary\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\nvalue\r\n--boundary--\r\nepilogue";

    @Test
    public void discardedPreambleAllocationDoesNotGrowWithItsLength() {
        java.lang.management.ThreadMXBean bean = ManagementFactory.getThreadMXBean();
        assumeTrue(bean instanceof ThreadMXBean && ((ThreadMXBean) bean).isThreadAllocatedMemorySupported());
        ThreadMXBean allocations = (ThreadMXBean) bean;
        if (!allocations.isThreadAllocatedMemoryEnabled()) {
            allocations.setThreadAllocatedMemoryEnabled(true);
        }
        decode(new GeneratedPreamble(1024, PART), 1);
        GeneratedPreamble input = new GeneratedPreamble(32 * 1024 * 1024, PART);
        long before = allocations.getThreadAllocatedBytes(Thread.currentThread().getId());
        decode(input, 1);
        long allocated = allocations.getThreadAllocatedBytes(Thread.currentThread().getId()) - before;
        System.out.println("32 MiB generated preamble: decoder-thread allocated bytes=" + allocated);
        assertTrue(allocated < 4 * 1024 * 1024, "Discarded preamble allocated " + allocated + " bytes");
    }

    @Test
    public void preambleCannotSupplyABoundaryInTheMiddleOfALine() {
        decode(new GeneratedPreamble(3, "--boundary\r\n--boundar\r\n" + PART), 1);
    }

    @Test
    public void preambleCanEndAtAnEmptyClosingBoundary() {
        decode(new GeneratedPreamble(65536, "\r\n--boundary-- \t"), 0);
    }

    @Test
    public void truncatedAndMalformedPreamblesCloseTheSource() {
        for (String suffix : new String[] { "", "\r", "\rX", "\n--boundary-junk\r\n", "\n--boundary \rX" }) {
            GeneratedPreamble input = new GeneratedPreamble(1024, suffix);
            assertThrows(HttpBadRequestException.class, () -> StreamingMultipartDecoder.decode(input, "boundary", MultipartLimits.DEFAULT));
            assertTrue(input.closed);
        }
    }

    private static void decode(GeneratedPreamble input, int count) {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        List<FileUpload> parts = Collections.emptyList();

        try {
            parts = StreamingMultipartDecoder.decode(input, "boundary", MultipartLimits.DEFAULT);
            assertEquals(count, parts.size());
            if (count != 0) {
                assertEquals("field", parts.get(0).name());
                assertEquals("value", parts.get(0).content().getString(0, 5, StandardCharsets.US_ASCII));
            }
            assertEquals(-1, input.read());
        } finally {
            parts.forEach(FileUpload::release);
            assertTrue(input.closed);
            assertEquals(allocations, metric.totalActiveAllocations());
            assertEquals(bytes, metric.totalActiveBytes());
        }
    }

    private static final class GeneratedPreamble extends InputStream {
        private       int                  remaining;
        private final ByteArrayInputStream suffix;
        private       boolean              closed;

        private GeneratedPreamble(int length, String suffix) {
            this.remaining = length;
            this.suffix = new ByteArrayInputStream(suffix.getBytes(StandardCharsets.US_ASCII));
        }

        @Override
        public int read() {
            if (this.remaining > 0) {
                this.remaining--;
                return 'p';
            }
            return this.suffix.read();
        }

        @Override
        public void close() {
            this.closed = true;
        }
    }
}
