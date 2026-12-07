/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.codec.http.HttpBadRequestException;
import net.hasor.neta.codec.http.multipart.FileUpload;
import net.hasor.neta.codec.http.multipart.MultipartLimits;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(autoCloseArguments = false, name = "case={index}", quoteTextArguments = false)
@MethodSource("cases")
public class StreamingMultipartFramingTest {
    private static final String PART = "Content-Disposition: form-data; name=\"field\"\r\n\r\nvalue";

    public static Collection<Object[]> cases() {
        return Arrays.asList(new Object[][] { { "--boundary\r\n" + PART + "\r\n--boundary--\r\n", false, 1 }, { "--boundary \t\r\n" + PART + "\r\n--boundary-- \t\r\n", false, 1 }, { "preamble\r\n--boundary\r\n" + PART + "\r\n--boundary \t\r\n" + PART + "\r\n--boundary--\r\nepilogue", false, 2 }, { "--boundary\r\n" + PART + "\r\n--boundary--", false, 1 }, { "--boundary\r\n" + PART + "\r\n--boundary-- \t", false, 1 }, { "--boundary\r\nContent-Disposition: form-data;\r\n\tname=\"field\"\r\n\r\nvalue\r\n--boundary--\r\n", false, 1 },
                { "--boundary\nContent-Disposition: form-data;\n name=\"field\"\n\nvalue\r\n--boundary--\r\n", false, 1 }, { "--boundary\r\n" + PART + "\r\n--boundary\r\n " + PART + "\r\n--boundary--\r\n", true, 0 }, { "--boundary\r\ninvalid\r\n Content-Disposition: form-data; name=\"field\"\r\n\r\nvalue\r\n--boundary--\r\n", true, 0 }, { "plain body without a boundary", true, 0 }, { "", true, 0 }, { "--boundary\r\n" + PART, true, 0 }, { "--boundary\r\n" + PART + "\r\n--boundary\r\n" + PART, true, 0 }, { "--boundary\r\n" + PART + "\r\n--boundary--junk\r\n", true, 0 },
                { "--boundary\r\n" + PART + "\r\n--boundary-\r\n", true, 0 }, { "--boundary\r\n" + PART + "\r\n--boundary--\r", true, 0 }, { "--boundary\r\n" + PART + "\r\n--boundary junk\r\n" + PART + "\r\n--boundary--\r\n", true, 0 } });
    }

    private final String  wire;
    private final boolean invalid;
    private final int     count;

    public StreamingMultipartFramingTest(String wire, boolean invalid, int count) {
        this.wire = wire;
        this.invalid = invalid;
        this.count = count;
    }

    @Test
    public void framingAndFailureCleanupCloseTheInput() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();
        boolean[] closed = { false };
        ByteArrayInputStream input = new ByteArrayInputStream(this.wire.getBytes(StandardCharsets.US_ASCII)) {
            @Override
            public void close() {
                closed[0] = true;
            }
        };
        List<FileUpload> parts = Collections.emptyList();
        boolean failed = false;

        try {
            try {
                parts = StreamingMultipartDecoder.decode(input, "boundary", MultipartLimits.DEFAULT);
                if (!this.invalid) {
                    assertEquals(this.count, parts.size());
                    for (FileUpload part : parts) {
                        assertEquals("value", part.content().getString(part.content().readerIndex(), part.content().readableBytes(), StandardCharsets.US_ASCII));
                    }
                    assertEquals(0, input.available());
                }
            } catch (HttpBadRequestException expected) {
                failed = true;
            }
            assertEquals(this.invalid, failed);
        } finally {
            parts.forEach(FileUpload::release);
            assertTrue(closed[0]);
            assertEquals(allocations, metric.totalActiveAllocations());
            assertEquals(bytes, metric.totalActiveBytes());
        }
    }
}
