/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.multipart;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class MultipartDecoderTest extends MultipartTestSupport {
    private static void writeStr(java.io.ByteArrayOutputStream output, String value) {
        output.writeBytes(value.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    public void testDecode_singleTextField() {
        String boundary = "testboundary";
        String body = "--testboundary\r\n" + "Content-Disposition: form-data; name=\"username\"\r\n" + "\r\n" + "alice\r\n" + "--testboundary--\r\n";
        ByteBuf input = toBuf(body);
        List<FileUpload> parts = java.util.Collections.emptyList();

        try {
            parts = MultipartDecoder.decode(input, boundary);
            assertEquals(1, parts.size());
            FileUpload fu = parts.get(0);
            assertEquals("username", fu.name());
            assertNull(fu.filename());
            assertNull(fu.contentType());
            String value = toString(fu.content());
            assertEquals("alice", value);
        } finally {
            parts.forEach(FileUpload::release);
            input.release();
        }
    }

    @Test
    public void testDecode_singleFileField() {
        String boundary = "bound";
        String body = "--bound\r\n" + "Content-Disposition: form-data; name=\"file\"; filename=\"hello.txt\"\r\n" + "Content-Type: text/plain\r\n" + "\r\n" + "file content here\r\n" + "--bound--\r\n";
        ByteBuf input = toBuf(body);
        List<FileUpload> parts = java.util.Collections.emptyList();

        try {
            parts = MultipartDecoder.decode(input, boundary);
            assertEquals(1, parts.size());
            FileUpload fu = parts.get(0);
            assertEquals("file", fu.name());
            assertEquals("hello.txt", fu.filename());
            assertEquals("text/plain", fu.contentType());
            assertEquals("file content here", toString(fu.content()));
        } finally {
            parts.forEach(FileUpload::release);
            input.release();
        }
    }

    @Test
    public void testDecode_multipleParts() {
        String boundary = "bound";
        String body = "--bound\r\n" + "Content-Disposition: form-data; name=\"field1\"\r\n" + "\r\n" + "value1\r\n" + "--bound\r\n" + "Content-Disposition: form-data; name=\"field2\"\r\n" + "\r\n" + "value2\r\n" + "--bound--\r\n";
        ByteBuf input = toBuf(body);
        List<FileUpload> parts = java.util.Collections.emptyList();

        try {
            parts = MultipartDecoder.decode(input, boundary);
            assertEquals(2, parts.size());
            assertEquals("field1", parts.get(0).name());
            assertEquals("value1", toString(parts.get(0).content()));
            assertEquals("field2", parts.get(1).name());
            assertEquals("value2", toString(parts.get(1).content()));
        } finally {
            parts.forEach(FileUpload::release);
            input.release();
        }
    }

    @Test
    public void testDecode_emptyBody() {
        List<FileUpload> parts = MultipartDecoder.decode(ByteBuf.EMPTY, "boundary");
        assertTrue(parts.isEmpty());
    }

    @Test
    public void testDecode_nullBoundaryThrows() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            ByteBuf input = toBuf("body");
            try {
                MultipartDecoder.decode(input, null);
            } finally {
                input.release();
            }
        });
    }

    @Test
    public void testDecode_emptyBoundaryThrows() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            ByteBuf input = toBuf("body");
            try {
                MultipartDecoder.decode(input, "");
            } finally {
                input.release();
            }
        });
    }

    @Test
    public void testDecode_binaryContent() {
        String boundary = "binbound";
        byte[] fileData = new byte[] { 0x00, 0x01, 0x02, (byte) 0xFF, (byte) 0xFE };
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        writeStr(bos, "--binbound\r\n");
        writeStr(bos, "Content-Disposition: form-data; name=\"bin\"; filename=\"data.bin\"\r\n");
        writeStr(bos, "Content-Type: application/octet-stream\r\n");
        writeStr(bos, "\r\n");
        bos.writeBytes(fileData);
        writeStr(bos, "\r\n--binbound--\r\n");
        ByteBuf input = toBuf(bos.toByteArray());
        List<FileUpload> parts = java.util.Collections.emptyList();

        try {
            parts = MultipartDecoder.decode(input, boundary);
            assertEquals(1, parts.size());
            FileUpload fu = parts.get(0);
            assertEquals("bin", fu.name());
            assertEquals("data.bin", fu.filename());
            assertEquals(fileData.length, fu.content().readableBytes());
            byte[] result = new byte[fileData.length];
            fu.content().readBytes(result, 0, result.length);
            assertArrayEquals(fileData, result);
        } finally {
            parts.forEach(FileUpload::release);
            input.release();
        }
    }
}
