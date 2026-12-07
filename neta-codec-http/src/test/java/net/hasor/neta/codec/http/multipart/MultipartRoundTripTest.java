/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.multipart;
import java.nio.charset.StandardCharsets;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class MultipartRoundTripTest extends MultipartTestSupport {
    @Test
    public void testRoundTrip_textField() {
        MultipartEncoder enc = new MultipartEncoder("rt1", StandardCharsets.UTF_8);
        enc.addField("username", "alice");
        byte[] encoded = enc.encode();

        String boundary = MultipartDecoder.extractBoundary(enc.contentType());
        ByteBuf input = toBuf(encoded);
        List<FileUpload> parts = java.util.Collections.emptyList();

        try {
            parts = MultipartDecoder.decode(input, boundary);

            assertEquals(1, parts.size());
            assertEquals("username", parts.get(0).name());
            assertEquals("alice", toString(parts.get(0).content()));
        } finally {
            parts.forEach(FileUpload::release);
            input.release();
        }
    }

    @Test
    public void testRoundTrip_fileUpload() {
        byte[] fileData = "PNG IMAGE DATA".getBytes(StandardCharsets.UTF_8);
        MultipartEncoder enc = new MultipartEncoder("rt2", StandardCharsets.UTF_8);
        enc.addFile("photo", "img.png", "image/png", fileData);
        byte[] encoded = enc.encode();

        String boundary = MultipartDecoder.extractBoundary(enc.contentType());
        ByteBuf input = toBuf(encoded);
        List<FileUpload> parts = java.util.Collections.emptyList();

        try {
            parts = MultipartDecoder.decode(input, boundary);

            assertEquals(1, parts.size());
            FileUpload fu = parts.get(0);
            assertEquals("photo", fu.name());
            assertEquals("img.png", fu.filename());
            assertEquals("image/png", fu.contentType());
            assertEquals("PNG IMAGE DATA", toString(fu.content()));
        } finally {
            parts.forEach(FileUpload::release);
            input.release();
        }
    }

    @Test
    public void testRoundTrip_multipleFields() {
        MultipartEncoder enc = new MultipartEncoder("rt3", StandardCharsets.UTF_8);
        enc.addField("a", "alpha").addField("b", "beta").addField("c", "gamma");
        byte[] encoded = enc.encode();

        String boundary = MultipartDecoder.extractBoundary(enc.contentType());
        ByteBuf input = toBuf(encoded);
        List<FileUpload> parts = java.util.Collections.emptyList();

        try {
            parts = MultipartDecoder.decode(input, boundary);

            assertEquals(3, parts.size());
            assertEquals("alpha", toString(parts.get(0).content()));
            assertEquals("beta", toString(parts.get(1).content()));
            assertEquals("gamma", toString(parts.get(2).content()));
        } finally {
            parts.forEach(FileUpload::release);
            input.release();
        }
    }

    @Test
    public void testRoundTrip_addPart() {
        ByteBuf content = toBuf("data from part");
        DefaultFileUpload part = new DefaultFileUpload("file", "out.dat", "application/octet-stream", content, null);

        try {
            MultipartEncoder enc = new MultipartEncoder("rt4", StandardCharsets.UTF_8);
            enc.addPart(part);
            byte[] encoded = enc.encode();

            String boundary = MultipartDecoder.extractBoundary(enc.contentType());
            ByteBuf input = toBuf(encoded);
            List<FileUpload> parts = java.util.Collections.emptyList();

            try {
                parts = MultipartDecoder.decode(input, boundary);

                assertEquals(1, parts.size());
                assertEquals("file", parts.get(0).name());
                assertEquals("out.dat", parts.get(0).filename());
                assertEquals("data from part", toString(parts.get(0).content()));
            } finally {
                parts.forEach(FileUpload::release);
                input.release();
            }
        } finally {
            part.release();
        }
    }
}
