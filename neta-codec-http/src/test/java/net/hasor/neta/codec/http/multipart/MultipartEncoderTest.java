/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.multipart;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class MultipartEncoderTest extends MultipartTestSupport {
    @Test
    public void testEncoder_contentType() {
        MultipartEncoder enc = new MultipartEncoder("testbound", StandardCharsets.UTF_8);
        assertEquals("multipart/form-data; boundary=testbound", enc.contentType());
    }

    @Test
    public void testEncoder_singleField() {
        MultipartEncoder enc = new MultipartEncoder("b1", StandardCharsets.UTF_8);
        enc.addField("name", "alice");
        byte[] encoded = enc.encode();
        String body = new String(encoded, StandardCharsets.UTF_8);
        assertTrue(body.contains("--b1\r\n"));
        assertTrue(body.contains("Content-Disposition: form-data; name=\"name\""));
        assertTrue(body.contains("\r\nalice\r\n"));
        assertTrue(body.contains("--b1--\r\n"));
    }

    @Test
    public void testEncoder_singleFile() {
        MultipartEncoder enc = new MultipartEncoder("b2", StandardCharsets.UTF_8);
        enc.addFile("avatar", "photo.png", "image/png", new byte[] { 1, 2, 3 });
        byte[] encoded = enc.encode();
        String body = new String(encoded, StandardCharsets.ISO_8859_1);
        assertTrue(body.contains("filename=\"photo.png\""));
        assertTrue(body.contains("Content-Type: image/png"));
    }

    @Test
    public void testEncoder_multipleParts() {
        MultipartEncoder enc = new MultipartEncoder("mb", StandardCharsets.UTF_8);
        enc.addField("f1", "v1").addField("f2", "v2");
        byte[] encoded = enc.encode();
        String body = new String(encoded, StandardCharsets.UTF_8);
        assertTrue(body.contains("name=\"f1\""));
        assertTrue(body.contains("\r\nv1\r\n"));
        assertTrue(body.contains("name=\"f2\""));
        assertTrue(body.contains("\r\nv2\r\n"));
    }

    @Test
    public void testEncoder_doesNotLeakWrappedPartBuffers() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long beforeTotalActive = metric.totalActiveAllocations();
        long beforeTotalActiveBytes = metric.totalActiveBytes();

        MultipartEncoder enc = new MultipartEncoder("rt-wrap", StandardCharsets.UTF_8);
        enc.addField("username", "alice");
        enc.addField("role", "admin");
        enc.addFile("avatar", "photo.png", "image/png", new byte[] { 1, 2, 3, 4 });
        byte[] encoded = enc.encode();

        assertTrue(encoded.length > 0);
        assertEquals(beforeTotalActive, metric.totalActiveAllocations());
        assertEquals(beforeTotalActiveBytes, metric.totalActiveBytes());
    }

    @Test
    public void testEncoder_nullBoundaryThrows() {
        assertThrows(IllegalArgumentException.class, () -> new MultipartEncoder(null, StandardCharsets.UTF_8));
    }

    @Test
    public void testEncoder_emptyBoundaryThrows() {
        assertThrows(IllegalArgumentException.class, () -> new MultipartEncoder("", StandardCharsets.UTF_8));
    }
}
