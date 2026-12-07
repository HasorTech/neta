/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.multipart;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.codec.http.HttpContentTooLargeException;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class MultipartLimitsTest {
    private static final String HEAD = "Content-Disposition: form-data; name=\"field\"\r\nX-Note: caf\u00e9\r\n continued\r\n\r\n";

    @Test
    public void configurationIsImmutableAndRequiresPositiveBudgets() {
        assertEquals(8192, MultipartLimits.DEFAULT.maxHeaderBytes());
        assertEquals(128, MultipartLimits.DEFAULT.maxParts());
        for (int invalid : new int[] { 0, -1, Integer.MIN_VALUE }) {
            assertThrows(IllegalArgumentException.class, () -> new MultipartLimits(invalid, 1));
            assertThrows(IllegalArgumentException.class, () -> new MultipartLimits(1, invalid));
        }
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
        ByteBuf input = ByteBuf.wrap(("prefix" + wire).getBytes(StandardCharsets.UTF_8));
        input.skipReadableBytes(6);
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        List<FileUpload> parts = Collections.emptyList();

        try {
            try {
                parts = limits == MultipartLimits.DEFAULT ? MultipartDecoder.decode(input, "b") : MultipartDecoder.decode(input, "b", StandardCharsets.UTF_8, limits);
                assertTrue(count >= 0, "Expected multipart resource rejection");
                assertEquals(count, parts.size());
                for (FileUpload part : parts)
                    assertEquals("value", part.content().getString(0, 5, StandardCharsets.US_ASCII));
            } catch (HttpContentTooLargeException expected) {
                assertEquals(-1, count);
                assertEquals(413, expected.statusCode());
            }
            assertEquals(6, input.readerIndex());
            assertEquals(1, input.refCnt());
        } finally {
            parts.forEach(FileUpload::release);
            try {
                assertEquals(allocations, metric.totalActiveAllocations());
                assertEquals(bytes, metric.totalActiveBytes());
            } finally {
                input.release();
            }
        }
    }
}
