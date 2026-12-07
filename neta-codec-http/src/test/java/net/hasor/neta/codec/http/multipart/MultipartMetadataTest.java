/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.multipart;
import java.nio.charset.StandardCharsets;
import java.util.*;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class MultipartMetadataTest {
    @Test
    public void foldedDispositionRetainsParametersAndQuotedWhitespace() {
        verifyDisposition("form-data;\r\n\tname=\"field\";\r\n filename=\"file \r\n\tname.txt\"", "field", "file \tname.txt");
    }

    @Test
    public void foldedValueCannotCreateAnotherHeader() {
        ByteBuf input = ByteBuf.wrap(("--boundary\r\nContent-Disposition: form-data; name=\"field\"\r\n" + "Content-Type: text/plain;\r\n\tcharset=ISO-8859-1\r\n" + "X-Note: first \r\n\tContent-Type: application/json\r\n\t \r\n last\r\n" + "\r\nvalue\r\n--boundary--\r\n").getBytes(StandardCharsets.US_ASCII));
        List<FileUpload> parts = Collections.emptyList();

        try {
            parts = MultipartDecoder.decode(input, "boundary");
            assertEquals(1, parts.size());
            assertEquals("text/plain;\tcharset=ISO-8859-1", parts.get(0).contentType());
            assertEquals("first \tContent-Type: application/json\t  last", parts.get(0).header("x-note"));
            assertEquals("value", parts.get(0).content().getString(0, 5, StandardCharsets.US_ASCII));
            assertEquals(1, input.refCnt());
        } finally {
            parts.forEach(FileUpload::release);
            input.release();
        }
    }

    @Test
    public void orphanContinuationIsRejectedWithoutTakingInputOwnership() {
        ByteBuf input = ByteBuf.wrap(("--boundary\r\n Content-Disposition: form-data; name=\"field\"" + "\r\n\r\nvalue\r\n--boundary--\r\n").getBytes(StandardCharsets.US_ASCII));
        try {
            assertThrows(net.hasor.neta.codec.http.HttpBadRequestException.class, () -> MultipartDecoder.decode(input, "boundary"));
            assertEquals(1, input.refCnt());
        } finally {
            input.release();
        }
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
        ByteBuf input = ByteBuf.wrap(("--boundary\r\nContent-Disposition: " + disposition + "\r\n\r\nvalue\r\n--boundary--\r\n").getBytes(StandardCharsets.US_ASCII));
        List<FileUpload> parts = Collections.emptyList();

        try {
            parts = MultipartDecoder.decode(input, "boundary");
            assertEquals(name == null ? 0 : 1, parts.size(), disposition);
            if (name != null) {
                assertEquals(name, parts.get(0).name());
                assertEquals(filename, parts.get(0).filename());
                assertEquals("value", parts.get(0).content().getString(0, 5, StandardCharsets.US_ASCII));
            }

            assertEquals(0, input.readerIndex());
            assertEquals(1, input.refCnt());
        } finally {
            parts.forEach(FileUpload::release);
            input.release();

            assertEquals(allocations, metric.totalActiveAllocations());
            assertEquals(bytes, metric.totalActiveBytes());
        }
    }

    @Test
    public void anAbsentAdditionalHeaderMapHasNoHeaderValues() {
        ByteBuf payload = ByteBuf.wrap(new byte[] { 1 });
        FileUpload part = new DefaultFileUpload("field", null, null, payload, null);

        try {
            assertNull(part.header("Content-ID"));
            assertNull(part.header(null));
            assertEquals(1, payload.refCnt());
        } finally {
            part.release();
        }
        assertEquals(0, payload.refCnt());
    }

    @Test
    public void emptyNameIsPresentAndNotTheSameAsMissingName() {
        verifyDecodedName("");
    }

    @Test
    public void quotedWhitespaceNameIsPreservedExactly() {
        verifyDecodedName(" \t ");
    }

    @Test
    public void partHeaderLookupDoesNotDependOnTheDefaultLocale() {
        Locale previous = Locale.getDefault();
        ByteBuf input = ByteBuf.wrap(wire("field"));
        List<FileUpload> parts = Collections.emptyList();

        try {
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            parts = MultipartDecoder.decode(input, "boundary");
            assertEquals(1, parts.size());
            FileUpload part = parts.get(0);
            assertEquals("form-data; name=\"field\"", part.header("CONTENT-DISPOSITION"));
            assertEquals("identifier", part.header("Content-Id"));
            assertEquals("identifier", part.header("content-id"));
            Locale.setDefault(Locale.ENGLISH);
            assertEquals("identifier", part.header("CONTENT-ID"));
        } finally {
            Locale.setDefault(previous);
            parts.forEach(FileUpload::release);
            input.release();
        }
    }

    @Test
    public void callerHeaderMapKeepsItsDocumentedReferenceAndCaseInsensitiveLookup() {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Content-ID", "first");
        ByteBuf payload = ByteBuf.wrap(new byte[] { 1 });
        FileUpload part = new DefaultFileUpload("field", null, null, payload, headers);

        try {
            assertEquals("first", part.header("content-id"));
            headers.put("Content-ID", "second");

            assertEquals("second", part.header("CONTENT-ID"));
            assertNull(part.header(null));
            assertNull(part.header("missing"));
            assertEquals(1, payload.refCnt());
        } finally {
            part.release();
        }
        assertEquals(0, payload.refCnt());
    }

    @Test
    public void nullNameRemainsRejectedWithoutTakingTheCallersReference() {
        ByteBuf payload = ByteBuf.wrap(new byte[] { 1 });
        try {
            assertThrows(IllegalArgumentException.class, () -> new DefaultFileUpload(null, payload));
            assertEquals(1, payload.refCnt());
        } finally {
            payload.release();
        }
    }

    private static byte[] wire(String name) {
        return ("--boundary\r\nContent-Disposition: form-data; name=\"" + name + "\"\r\nContent-ID: identifier\r\n\r\nvalue\r\n--boundary--\r\n").getBytes(StandardCharsets.US_ASCII);
    }

    private static void verifyDecodedName(String name) {
        ByteBuf input = ByteBuf.wrap(wire(name));
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        List<FileUpload> parts = Collections.emptyList();

        try {
            parts = MultipartDecoder.decode(input, "boundary");
            assertEquals(1, parts.size());
            assertEquals(name, parts.get(0).name());
            assertEquals("value", parts.get(0).content().getString(0, 5, StandardCharsets.US_ASCII));
            assertEquals(0, input.readerIndex());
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
