/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.multipart;
import java.util.LinkedHashMap;
import java.util.Map;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

public class MultipartFilePartTest extends MultipartTestSupport {
    @Test
    public void testDefaultFileUpload_basicFields() {
        ByteBuf content = toBuf("hello");
        DefaultFileUpload fu = new DefaultFileUpload("field1", "file.txt", "text/plain", content, null);

        try {
            assertEquals("field1", fu.name());
            assertEquals("file.txt", fu.filename());
            assertEquals("text/plain", fu.contentType());
            assertEquals(5, fu.content().readableBytes());
        } finally {
            fu.release();
        }
    }

    @Test
    public void testDefaultFileUpload_nullNameThrows() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            ByteBuf input = toBuf("x");
            try {
                new DefaultFileUpload(null, null, null, input, null);
            } finally {
                input.release();
            }
        });
    }

    @Test
    public void testDefaultFileUpload_nullContentThrows() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new DefaultFileUpload("field", null, null, null, null);
        });
    }

    @Test
    public void testDefaultFileUpload_header() {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("content-type", "application/octet-stream");
        headers.put("x-custom", "value");
        DefaultFileUpload fu = new DefaultFileUpload("f", null, "application/octet-stream", toBuf("data"), headers);
        try {
            assertEquals("application/octet-stream", fu.header("content-type"));
            assertEquals("value", fu.header("x-custom"));
            assertNull(fu.header("missing"));
        } finally {
            fu.release();
        }
    }
}
