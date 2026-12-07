/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.multipart;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.codec.http.HttpBadRequestException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@ParameterizedClass(name = "case={index}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("cases")
public class MultipartFramingTest {
    private static final String PART               = "Content-Disposition: form-data; name=\"field\"\r\n\r\nvalue";
    private static final String DUPLICATES         = "--boundary\r\nContent-Disposition: form-data; name=field\r\nContent-Type: application/json\r\n" + "X-Note: line\r\n\tcontinues\r\nCONTENT-TYPE: text/plain\r\n\r\nvalue\r\n\r\n--boundary--\r\n";
    private static final String INCOMPLETE_HEADERS = "--boundary\r\nContent-Disposition: form-data; name=field\r\n--boundary--\r\n";
    private static final String MALFORMED_HEADER   = "--boundary\r\nMissing-Colon\r\n" + PART + "\r\n--boundary--\r\n";
    private static final String HEADER_ONLY_RANGE  = "--boundary\r\nContent-Range: example opaque\r\n\r\n--boundary--";

    public static Collection<Object[]> cases() {
        return Arrays.asList(new Object[][] { { "--boundary\r\n" + PART + "\r\n--boundary--\r\n", false, 1 }, { "--boundary \t\r\n" + PART + "\r\n--boundary-- \t\r\n", false, 1 }, { "preamble\r\n--boundary\r\n" + PART + "\r\n--boundary \t\r\n" + PART + "\r\n--boundary--\r\nepilogue", false, 2 }, { "--boundary\r\n" + PART + "\r\n--boundary--", false, 1 }, { "--boundary\r\n" + PART + "\r\n--boundary-- \t", false, 1 }, { "--boundary\r\nContent-Disposition: form-data;\r\n\tname=\"field\"\r\n\r\nvalue\r\n--boundary--\r\n", false, 1 },
                { "--boundary\nContent-Disposition: form-data;\n name=\"field\"\n\nvalue\r\n--boundary--\r\n", false, 1 }, { "--boundary\r\n" + PART + "\r\n--boundary\r\n " + PART + "\r\n--boundary--\r\n", true, 0 }, { "--boundary\r\ninvalid\r\n Content-Disposition: form-data; name=\"field\"\r\n\r\nvalue\r\n--boundary--\r\n", true, 0 }, { "plain body without a boundary", true, 0 }, { "--boundary\r\n" + PART, true, 0 }, { "--boundary\r\n" + PART + "\r\n--boundary\r\n" + PART, true, 0 }, { "--boundary\r\n" + PART + "\r\n--boundary--junk\r\n", true, 0 },
                { "--boundary\r\n" + PART + "\r\n--boundary-\r\n", true, 0 }, { "--boundary\r\n" + PART + "\r\n--boundary--\r", true, 0 }, { "--boundary\r\n" + PART + "\r\n--boundary junk\r\n" + PART + "\r\n--boundary--\r\n", true, 0 }, { DUPLICATES, false, 1 }, { INCOMPLETE_HEADERS, false, 0 }, { MALFORMED_HEADER, false, 1 }, { HEADER_ONLY_RANGE, false, 0 } });
    }

    private final String  wire;
    private final boolean invalid;
    private final int     count;

    public MultipartFramingTest(String wire, boolean invalid, int count) {
        this.wire = wire;
        this.invalid = invalid;
        this.count = count;
    }

    @Test
    public void framingAndFailureCleanupPreserveTheBorrowedInput() {
        verifyFraming(ByteBuf.wrap(("prefix" + this.wire).getBytes(StandardCharsets.US_ASCII)));
    }

    @Test
    public void framingAndFailureCleanupPreserveReadOnlyDirectInput() {
        byte[] data = ("prefix" + this.wire).getBytes(StandardCharsets.US_ASCII);
        ByteBuffer direct = ByteBuffer.allocateDirect(data.length);
        direct.put(data).flip();
        verifyFraming(ByteBuf.wrap(direct.asReadOnlyBuffer()));
    }

    @Test
    public void partVisitorKeepsRepeatedFieldsAndReportsReadableOffsets() {
        ByteBuf input = ByteBuf.wrap(("prefix" + this.wire).getBytes(StandardCharsets.US_ASCII));
        input.skipReadableBytes(6);
        List<String> payloads = new ArrayList<>();
        boolean duplicates = StringUtils.equals(this.wire, DUPLICATES);
        boolean headerOnlyRange = StringUtils.equals(this.wire, HEADER_ONLY_RANGE);
        MultipartDecoder.PartVisitor visitor = (headers, offset, length) -> {
            payloads.add(input.getString(offset, length, StandardCharsets.US_ASCII));
            if (headerOnlyRange) {
                assertEquals(List.of("example opaque"), headers.get("content-range"));
            }
            if (duplicates) {
                assertEquals(List.of("content-disposition", "content-type", "x-note"), new ArrayList<>(headers.keySet()));
                assertEquals(List.of("application/json", "text/plain"), headers.get("content-type"));
                assertEquals(List.of("line\tcontinues"), headers.get("x-note"));
                assertThrows(UnsupportedOperationException.class, () -> headers.get("content-type").add("other"));
                assertThrows(UnsupportedOperationException.class, () -> headers.put("x-extra", List.of("unused")));
            }
        };

        try {
            if (this.invalid || StringUtils.equals(this.wire, INCOMPLETE_HEADERS) || StringUtils.equals(this.wire, MALFORMED_HEADER)) {
                assertThrows(HttpBadRequestException.class, () -> MultipartDecoder.visitParts(input, "boundary", MultipartLimits.DEFAULT, visitor));
            } else {
                MultipartDecoder.visitParts(input, "boundary", MultipartLimits.DEFAULT, visitor);
                if (headerOnlyRange) {
                    assertEquals(List.of(""), payloads);
                } else {
                    assertEquals(Collections.nCopies(this.count, duplicates ? "value\r\n" : "value"), payloads);
                }
            }
            assertEquals(6, input.readerIndex());
            assertEquals(this.wire.length(), input.readableBytes());
            assertEquals(1, input.refCnt());
        } finally {
            input.release();
        }
    }

    private void verifyFraming(ByteBuf input) {
        input.skipReadableBytes(6);
        int reader = input.readerIndex();
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations();
        long bytes = metric.totalActiveBytes();
        List<FileUpload> parts = Collections.emptyList();
        boolean failed = false;

        try {
            try {
                parts = MultipartDecoder.decode(input, "boundary");
                if (!this.invalid) {
                    assertEquals(this.count, parts.size());
                    for (FileUpload part : parts) {
                        boolean duplicates = StringUtils.equals(this.wire, DUPLICATES);
                        assertEquals(duplicates ? "value\r\n" : "value", part.content().getString(part.content().readerIndex(), part.content().readableBytes(), StandardCharsets.US_ASCII));
                        if (duplicates) {
                            assertEquals("text/plain", part.contentType());
                        }
                    }
                }
            } catch (HttpBadRequestException expected) {
                failed = true;
            }
            assertEquals(this.invalid, failed);
            assertEquals(reader, input.readerIndex());
            assertEquals(this.wire.length(), input.readableBytes());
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
