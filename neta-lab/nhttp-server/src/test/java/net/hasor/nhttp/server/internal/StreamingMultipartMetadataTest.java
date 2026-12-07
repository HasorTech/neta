/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.codec.http.multipart.FileUpload;
import net.hasor.neta.codec.http.multipart.MultipartLimits;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class StreamingMultipartMetadataTest {
    @Test
    public void foldedDispositionRetainsParametersAndQuotedWhitespace() {
        verifyDisposition("form-data;\r\n\tname=\"field\";\r\n filename=\"file \r\n\tname.txt\"", "field", "file \tname.txt");
    }

    @Test
    public void foldedValueCannotCreateAnotherHeader() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        ByteArrayInputStream input = new ByteArrayInputStream(("--boundary\r\nContent-Disposition: form-data; name=\"field\"\r\n" + "Content-Type: text/plain;\r\n\tcharset=ISO-8859-1\r\n" + "X-Note: first \r\n\tContent-Type: application/json\r\n\t \r\n last\r\n" + "\r\nvalue\r\n--boundary--\r\n").getBytes(StandardCharsets.US_ASCII));
        List<FileUpload> parts = Collections.emptyList();

        try {
            parts = StreamingMultipartDecoder.decode(input, "boundary", MultipartLimits.DEFAULT);
            assertEquals(1, parts.size());
            assertEquals("text/plain;\tcharset=ISO-8859-1", parts.get(0).contentType());
            assertEquals("first \tContent-Type: application/json\t  last", parts.get(0).header("x-note"));
            assertEquals("value", parts.get(0).content().getString(0, 5, StandardCharsets.US_ASCII));
        } finally {
            parts.forEach(FileUpload::release);
            assertEquals(allocations, metric.totalActiveAllocations());
            assertEquals(bytes, metric.totalActiveBytes());
        }
    }

    @Test
    public void orphanContinuationIsRejectedAndClosesInput() {
        boolean[] closed = { false };
        ByteArrayInputStream input = new ByteArrayInputStream(("--boundary\r\n Content-Disposition: form-data; name=\"field\"" + "\r\n\r\nvalue\r\n--boundary--\r\n").getBytes(StandardCharsets.US_ASCII)) {
            @Override
            public void close() {
                closed[0] = true;
            }
        };
        assertThrows(net.hasor.neta.codec.http.HttpBadRequestException.class, () -> StreamingMultipartDecoder.decode(input, "boundary", MultipartLimits.DEFAULT));
        assertTrue(closed[0]);
    }

    @Test
    public void filenameBeforeNameDoesNotBecomeTheFieldName() {
        verifyDisposition("form-data; filename=\"upload.txt\"; name=\"field\"", "field", "upload.txt");
    }

    @Test
    public void extensionParameterSuffixDoesNotBecomeTheFieldName() {
        verifyDisposition("form-data; x-name=\"decoy\"; name=\"field\"", "field", null);
    }

    @Test
    public void quotedExtensionValueCannotSupplyTheFieldName() {
        verifyDisposition("form-data; note=\"name=decoy\"; name=\"field\"", "field", null);
    }

    @Test
    public void quotedPairsAreDecodedInTheFieldName() {
        verifyDisposition("form-data; name=\"field\\\"\\\\id\"", "field\"\\id", null);
    }

    @Test
    public void parameterNamesAndMimeWhitespaceAreParsedWithoutChangingValues() {
        verifyDisposition("form-data ; NAME \t= \t{field} ; FILENAME = upload.txt", "{field}", "upload.txt");
    }

    @Test
    public void quotedSeparatorsAndFilenameEscapesRemainData() {
        verifyDisposition("form-data; name=\"field;id\"; filename=\"file\\\"\\\\name;id.txt\"", "field;id", "file\"\\name;id.txt");
    }

    @Test
    public void missingOrMalformedNameDoesNotPublishAPart() {
        for (String disposition : new String[] { "form-data; filename=\"upload.txt\"", "form-data; x-name=\"decoy\"", "form-data; note=\"name=decoy\"", "form-data; name=\"unterminated", "form-data; name=\"escaped\\", "form-data; name=\"field\"junk", "form-data; name=\"field\"; note=\"unterminated" }) {
            verifyDisposition(disposition, null, null);
        }
    }

    private static void verifyDisposition(String disposition, String name, String filename) {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        ByteArrayInputStream input = new ByteArrayInputStream(("--boundary\r\nContent-Disposition: " + disposition + "\r\n\r\nvalue\r\n--boundary--\r\n").getBytes(StandardCharsets.US_ASCII));
        List<FileUpload> parts = Collections.emptyList();

        try {
            parts = StreamingMultipartDecoder.decode(input, "boundary", MultipartLimits.DEFAULT);
            assertEquals(name == null ? 0 : 1, parts.size(), disposition);
            if (name != null) {
                assertEquals(name, parts.get(0).name());
                assertEquals(filename, parts.get(0).filename());
                assertEquals("value", parts.get(0).content().getString(0, 5, StandardCharsets.US_ASCII));
            }
        } finally {
            parts.forEach(FileUpload::release);
            assertEquals(allocations, metric.totalActiveAllocations());
            assertEquals(bytes, metric.totalActiveBytes());
        }
    }

    @Test
    public void emptyNameIsNotMissing() {
        verifyNameAndHeaders("");
    }

    @Test
    public void whitespaceNameIsPreserved() {
        verifyNameAndHeaders(" \t ");
    }

    @Test
    public void headerLookupDoesNotDependOnLocale() {
        verifyNameAndHeaders("field");
    }

    private static void verifyNameAndHeaders(String name) {
        Locale previous = Locale.getDefault();
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        String wire = "--boundary\r\nContent-Disposition: form-data; name=\"" + name + "\"\r\nContent-ID: identifier\r\n\r\nvalue\r\n--boundary--\r\n";
        boolean[] closed = { false };
        ByteArrayInputStream input = new ByteArrayInputStream(wire.getBytes(StandardCharsets.US_ASCII)) {
            @Override
            public void close() {
                closed[0] = true;
            }
        };
        List<FileUpload> parts = Collections.emptyList();

        try {
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            parts = StreamingMultipartDecoder.decode(input, "boundary", MultipartLimits.DEFAULT);

            assertEquals(1, parts.size());
            assertEquals(name, parts.get(0).name());
            assertEquals("value", parts.get(0).content().getString(0, 5, StandardCharsets.US_ASCII));
            assertEquals("form-data; name=\"" + name + "\"", parts.get(0).header("CONTENT-DISPOSITION"));
            assertEquals("identifier", parts.get(0).header("content-id"));
            assertEquals("identifier", parts.get(0).header("CONTENT-ID"));
            assertEquals(0, input.available());
        } finally {
            Locale.setDefault(previous);
            parts.forEach(FileUpload::release);

            assertTrue(closed[0]);
            assertEquals(allocations, metric.totalActiveAllocations());
            assertEquals(bytes, metric.totalActiveBytes());
        }
    }
}
