/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.*;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.codec.http.HttpBadRequestException;
import net.hasor.neta.codec.http.HttpContentTooLargeException;
import net.hasor.neta.codec.http.multipart.FileUpload;
import net.hasor.neta.codec.http.multipart.MultipartLimits;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServerConfig;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class StreamingMultipartLimitsTest {
    private static final String HEAD = "Content-Disposition: form-data; name=\"field\"\r\nX-Note: caf\u00e9\r\n continued\r\n\r\n";

    @Test
    public void serverConfigurationRetainsTheExplicitImmutableLimits() {
        MultipartLimits limits = new MultipartLimits(256, 2);
        assertSame(MultipartLimits.DEFAULT, ServerConfig.builder().build().getMultipartLimits());
        assertSame(limits, ServerConfig.builder().multipartLimits(limits).build().getMultipartLimits());
        assertThrows(NullPointerException.class, () -> ServerConfig.builder().multipartLimits(null));
        assertThrows(NullPointerException.class, () -> new NetaHttpServer().multipartLimits(null));
    }

    @Test
    public void exactWireBudgetResetsForEveryPart() {
        verify(("--b\r\n" + HEAD + "value\r\n").repeat(2) + "--b--\r\n", new MultipartLimits(HEAD.getBytes(StandardCharsets.UTF_8).length, 2), 2);
    }

    @Test
    public void foldingAndMultibyteValuesCannotBypassTheWireBudget() {
        verify("--b\r\n" + HEAD + "value\r\n--b--\r\n", new MultipartLimits(HEAD.getBytes(StandardCharsets.UTF_8).length - 1, 2), -1);
        verify("--b\r\nX: x\r\n" + " \r\n".repeat(100) + "\r\nvalue\r\n--b--\r\n", new MultipartLimits(64, 2), -1);
        verify("--b\r\n" + "X: x\r\n".repeat(100) + "\r\nvalue\r\n--b--\r\n", new MultipartLimits(64, 2), -1);
    }

    @Test
    public void laterRejectionReleasesEarlierPartsAndCountsDiscardedParts() {
        String first = "--b\r\n" + HEAD + "value\r\n";
        verify(first + "--b\r\nX: ignored\r\n\r\nvalue\r\n" + first + "--b--\r\n", new MultipartLimits(256, 2), -1);
        verify(first + "--b\r\nX: " + "x".repeat(256) + "\r\n\r\nvalue\r\n--b--\r\n", new MultipartLimits(256, 2), -1);
    }

    @Test
    public void configuredBudgetsCanExceedTheDefaults() {
        verify("--b\r\n" + HEAD.replace("\r\n\r\n", "\r\nX: " + "x".repeat(8192) + "\r\n\r\n") + "value\r\n--b--\r\n", new MultipartLimits(16384, 1), 1);
        verify(("--b\r\n" + HEAD + "value\r\n").repeat(129) + "--b--\r\n", new MultipartLimits(256, 129), 129);
        verify("--b\r\n" + HEAD + "value\r\n--b--\r\n", new MultipartLimits(Integer.MAX_VALUE, Integer.MAX_VALUE), 1);
    }

    @Test
    public void unterminatedHeaderFailsAtTheFirstExcessByte() {
        byte[] wire = ("--b\r\nX: " + "x".repeat(4096)).getBytes(StandardCharsets.US_ASCII);
        ByteArrayInputStream input = new ByteArrayInputStream(wire);
        assertThrows(HttpContentTooLargeException.class, () -> StreamingMultipartDecoder.decode(input, "b", new MultipartLimits(64, 1)));
        assertEquals(wire.length - 5 - 65, input.available());
    }

    @Test
    public void headerBudgetFailureKeepsCloseFailureSuppressedAndReleasesEarlierParts() {
        IOException closeFailure = new IOException("close failed");
        String first = "--b\r\n" + HEAD + "value\r\n";
        withFailingSource(first + "--b\r\nX: " + "x".repeat(300), -1, closeFailure, null, failure -> {
            assertInstanceOf(HttpContentTooLargeException.class, failure, failure.toString());
            assertEquals(1, failure.getSuppressed().length);
            assertSame(closeFailure, failure.getSuppressed()[0]);
        });
    }

    @Test
    public void successfulParseDoesNotPublishPartsWhenInputCloseFails() {
        IOException closeFailure = new IOException("close failed");
        withFailingSource("--b\r\n" + HEAD + "value\r\n--b--\r\n", -1, closeFailure, null, failure -> {
            assertInstanceOf(HttpBadRequestException.class, failure, failure.toString());
            assertSame(closeFailure, failure.getCause());
        });
    }

    @Test
    public void uncheckedInputCloseFailureStillReleasesCreatedParts() {
        RuntimeException closeFailure = new IllegalStateException("close failed");
        withFailingSource("--b\r\n" + HEAD + "value\r\n--b--\r\n", -1, null, closeFailure, failure -> assertSame(closeFailure, failure));
    }

    @Test
    public void sourceFailureAtEachLaterPartStageReleasesEarlierParts() {
        String first = "--b\r\n" + HEAD + "value\r\n";
        String second = "--b\r\n" + HEAD + "value\r\n--b--\r\n";

        for (int offset : new int[] { 1, 10, second.indexOf("value") + 2, second.length() - 3 }) {
            int failAt = first.getBytes(StandardCharsets.UTF_8).length + second.substring(0, offset).getBytes(StandardCharsets.UTF_8).length;
            withFailingSource(first + second, failAt, null, null, failure -> {
                assertInstanceOf(HttpBadRequestException.class, failure, failure.toString());
                assertEquals("read failed", failure.getCause().getMessage());
            });
        }
    }

    @Test
    public void immutableBudgetsAreIndependentAcrossConcurrentRequests() throws Exception {
        MultipartLimits limits = new MultipartLimits(256, 1);
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        ExecutorService workers = Executors.newFixedThreadPool(8);
        CountDownLatch ready = new CountDownLatch(8), start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        byte[] valid = ("--b\r\n" + HEAD + "value\r\n--b--\r\n").getBytes(StandardCharsets.UTF_8);
        byte[] rejected = ("--b\r\n" + HEAD + "value\r\n--b\r\n").getBytes(StandardCharsets.UTF_8);

        try {
            for (int task = 0; task < 8; task++) {
                futures.add(workers.submit(() -> {
                    ready.countDown();
                    start.await();
                    for (int i = 0; i < 32; i++) {
                        assertThrows(HttpContentTooLargeException.class, () -> StreamingMultipartDecoder.decode(new ByteArrayInputStream(rejected), "b", limits));
                        List<FileUpload> parts = StreamingMultipartDecoder.decode(new ByteArrayInputStream(valid), "b", limits);
                        try {
                            assertEquals(1, parts.size());
                            assertEquals("value", parts.get(0).content().getString(0, 5, StandardCharsets.US_ASCII));
                        } finally {
                            parts.forEach(FileUpload::release);
                        }
                    }

                    return null;
                }));
            }
            assertTrue(ready.await(3, TimeUnit.SECONDS));

            start.countDown();
            for (Future<?> future : futures)
                future.get(10, TimeUnit.SECONDS);
        } finally {
            start.countDown();
            workers.shutdownNow();

            assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
            assertEquals(allocations, metric.totalActiveAllocations());
            assertEquals(bytes, metric.totalActiveBytes());
        }
    }

    private static void withFailingSource(String wire, int failAt, IOException closeFailure, RuntimeException uncheckedClose, java.util.function.Consumer<RuntimeException> check) {
        byte[] data = wire.getBytes(StandardCharsets.UTF_8);
        int[] closed = { 0 };
        InputStream input = new InputStream() {
            private int position;

            @Override
            public int read() throws IOException {
                if (this.position == failAt) {
                    throw new IOException("read failed");
                }
                return this.position == data.length ? -1 : data[this.position++] & 0xff;
            }

            @Override
            public void close() throws IOException {
                closed[0]++;
                if (closeFailure != null) {
                    throw closeFailure;
                }
                if (uncheckedClose != null) {
                    throw uncheckedClose;
                }
            }
        };

        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        List<FileUpload> parts = Collections.emptyList();

        try {
            try {
                parts = StreamingMultipartDecoder.decode(input, "b", new MultipartLimits(256, 2));
                fail("Source failure must prevent publication");
            } catch (RuntimeException failure) {
                check.accept(failure);
            }
        } finally {
            parts.forEach(FileUpload::release);
            assertEquals(1, closed[0]);
            assertEquals(allocations, metric.totalActiveAllocations());
            assertEquals(bytes, metric.totalActiveBytes());
        }
    }

    @Test
    public void defaultHeaderLimitRejectsBeforePublishingAPart() {
        reject("--b\r\nContent-Disposition: form-data; name=\"field\"\r\nX-Long: " + "x".repeat(8192) + "\r\n\r\nvalue\r\n--b--\r\n");
    }

    @Test
    public void defaultPartLimitCountsSkippedParts() {
        reject("--b\r\nX-Ignored: yes\r\n\r\nvalue\r\n".repeat(129) + "--b--\r\n");
    }

    @Test
    public void emptyHeaderAreaDoesNotChargeBodyBytes() {
        for (String lineEnd : new String[] { "\r\n", "\n" }) {
            for (String body : new String[] { "", "value", "x".repeat(128) }) {
                verify("--b\r\n" + lineEnd + body + "\r\n--b--\r\n", new MultipartLimits(lineEnd.length(), 1), 0);
            }
        }
        verify("--b\r\n\r\nvalue\r\n--b--\r\n", new MultipartLimits(1, 1), -1);
    }

    @Test
    public void bodyTextCannotSupplyMissingPartHeaders() {
        String ignored = "--b\r\n\r\nContent-Disposition: form-data; name=\"forged\"\r\n\r\nvalue\r\n";
        verify(ignored + "--b--\r\n", new MultipartLimits(256, 1), 0);
        verify(ignored + "--b\r\n" + HEAD + "value\r\n--b--\r\n", new MultipartLimits(256, 2), 1);
    }

    @Test
    public void emptyHeaderPartsStillConsumeThePartBudget() {
        String part = "--b\r\n\r\nvalue\r\n";
        verify(part.repeat(2) + "--b--\r\n", new MultipartLimits(2, 2), 0);
        verify(part.repeat(2) + "--b--\r\n", new MultipartLimits(2, 1), -1);
    }

    private static void reject(String wire) {
        verify(wire, MultipartLimits.DEFAULT, -1);
    }

    private static void verify(String wire, MultipartLimits limits, int count) {
        boolean[] closed = { false };
        ByteArrayInputStream input = new ByteArrayInputStream(wire.getBytes(StandardCharsets.UTF_8)) {
            @Override
            public void close() {
                closed[0] = true;
            }
        };
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        List<FileUpload> parts = Collections.emptyList();

        try {
            try {
                parts = StreamingMultipartDecoder.decode(input, "b", limits);
                assertTrue(count >= 0, "Expected multipart resource rejection");
                assertEquals(count, parts.size());
                for (FileUpload part : parts)
                    assertEquals("value", part.content().getString(0, 5, StandardCharsets.US_ASCII));
            } catch (HttpContentTooLargeException expected) {
                assertEquals(-1, count);
                assertEquals(413, expected.statusCode());
            }
        } finally {
            parts.forEach(FileUpload::release);
            assertTrue(closed[0]);
            assertEquals(allocations, metric.totalActiveAllocations());
            assertEquals(bytes, metric.totalActiveBytes());
        }
    }
}
