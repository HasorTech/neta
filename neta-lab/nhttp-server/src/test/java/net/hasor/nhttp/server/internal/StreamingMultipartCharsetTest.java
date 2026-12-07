/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.codec.http.multipart.FileUpload;
import net.hasor.neta.codec.http.multipart.MultipartDecoder;
import net.hasor.neta.codec.http.multipart.MultipartLimits;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "name={0},filename={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class StreamingMultipartCharsetTest {

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { "caf\u00e9", "r\u00e9sum\u00e9.txt" }, { "\u5b57\u6bb5", "\u6587\u4ef6.bin" }, { "cafe\u0301", "re\u0301sume\u0301.txt" }, { "field-\uD83D\uDE80", "file-\uD83D\uDE80.bin" } });
    }

    private final String name;
    private final String filename;

    public StreamingMultipartCharsetTest(String name, String filename) {
        this.name = name;
        this.filename = filename;
    }

    @Test
    public void aggregateDefaultPreservesUtf8MetadataAndBinaryContent() {
        ByteBuf input = ByteBuf.wrap(wire());
        List<FileUpload> parts = List.of();

        try {
            parts = MultipartDecoder.decode(input, "boundary");
            verify(parts);
            assertEquals(0, input.readerIndex());
            assertEquals(1, input.refCnt());
        } finally {
            parts.forEach(FileUpload::release);
            input.release();
        }
    }

    @Test
    public void streamingDefaultPreservesUtf8MetadataAndBinaryContent() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        boolean[] closed = { false };
        ByteArrayInputStream input = new ByteArrayInputStream(wire()) {
            @Override
            public void close() {
                closed[0] = true;
            }
        };
        List<FileUpload> parts = List.of();

        try {
            parts = StreamingMultipartDecoder.decode(input, "boundary", MultipartLimits.DEFAULT);
            verify(parts);
            assertEquals(0, input.available());
        } finally {
            parts.forEach(FileUpload::release);
            assertTrue(closed[0]);
            assertEquals(allocations, metric.totalActiveAllocations());
            assertEquals(bytes, metric.totalActiveBytes());
        }
    }

    private String disposition() {
        return "form-data; name=\"" + this.name + "\"; filename=\"" + this.filename + "\"";
    }

    private byte[] wire() {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        output.writeBytes(("--boundary\r\nContent-Disposition: " + disposition() + "\r\nContent-Type: application/octet-stream\r\n\r\n").getBytes(StandardCharsets.UTF_8));
        output.writeBytes(payload());
        output.writeBytes("\r\n--boundary--\r\n".getBytes(StandardCharsets.US_ASCII));
        return output.toByteArray();
    }

    private void verify(List<FileUpload> parts) {
        assertEquals(1, parts.size());
        FileUpload part = parts.get(0);
        assertEquals(this.name, part.name());
        assertEquals(this.filename, part.filename());
        assertEquals(disposition(), part.header("Content-Disposition"));
        assertArrayEquals(payload(), part.content().asByteArray());
    }

    private static byte[] payload() {
        byte[] bytes = new byte[256];
        for (int i = 0; i < bytes.length; i++)
            bytes[i] = (byte) i;

        return bytes;
    }
}
