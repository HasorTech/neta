/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.cookie;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

public class CookieEncoderTest extends CookieTestSupport {
    @Test
    public void testCookieEncoderSingleCookie() {
        Cookie c = new DefaultCookie("session", "abc");

        assertEquals("session=abc", CookieEncoder.encode(c));
    }

    @Test
    public void testCookieEncoderMultipleCookiesVararg() {
        Cookie c1 = new DefaultCookie("a", "1");
        Cookie c2 = new DefaultCookie("b", "2");
        Cookie c3 = new DefaultCookie("c", "3");

        assertEquals("a=1; b=2; c=3", CookieEncoder.encode(c1, c2, c3));
    }

    @Test
    public void testCookieEncoderCollection() {
        List<Cookie> list = Arrays.asList(//
                new DefaultCookie("x", "10"), //
                new DefaultCookie("y", "20"));

        assertEquals("x=10; y=20", CookieEncoder.encode(list));
    }

    @Test
    public void testCookieEncoderPreservesDuplicateNames() {
        Cookie c1 = new DefaultCookie("sid", "old");
        Cookie c2 = new DefaultCookie("sid", "new");

        assertEquals("sid=old; sid=new", CookieEncoder.encode(c1, c2));
    }

    @Test
    public void testCookieEncoderNullThrows() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            CookieEncoder.encode((Cookie[]) null);
        });
    }

    @Test
    public void testCookieEncoderEmptyArrayThrows() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            CookieEncoder.encode();
        });
    }

    @Test
    public void testCookieEncoderEmptyCollectionThrows() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            CookieEncoder.encode(Collections.emptyList());
        });
    }

    @Test
    public void testCookieEncoderOnlyTransmitsNameAndValue() {
        // Encoder for request Cookie header must NOT include attributes like Path, Domain
        DefaultCookie c = new DefaultCookie("s", "v").setPath("/").setDomain("a.com").setHttpOnly(true);
        String encoded = CookieEncoder.encode(c);

        assertEquals("s=v", encoded);
        assertFalse(encoded.contains("Path"));
        assertFalse(encoded.contains("Domain"));
        assertFalse(encoded.contains("HttpOnly"));
    }

    @Test
    public void testByteBufCookieEncoderSingleCookie() {
        ByteBuf buf = ByteBufUtils.DEFAULT_ALLOCATOR.buffer();
        try {
            CookieEncoder.encode(buf, new DefaultCookie("session", "abc"));

            assertEquals("session=abc", bufToString(buf));
        } finally {
            buf.free();
        }
    }

    @Test
    public void testByteBufCookieEncoderMultipleCookies() {
        ByteBuf buf = ByteBufUtils.DEFAULT_ALLOCATOR.buffer();
        try {
            Cookie c1 = new DefaultCookie("a", "1");
            Cookie c2 = new DefaultCookie("b", "2");
            Cookie c3 = new DefaultCookie("c", "3");

            CookieEncoder.encode(buf, c1, c2, c3);
            assertEquals("a=1; b=2; c=3", bufToString(buf));
        } finally {
            buf.free();
        }
    }

    @Test
    public void testByteBufCookieEncoderCollection() {
        ByteBuf buf = ByteBufUtils.DEFAULT_ALLOCATOR.buffer();
        try {
            List<Cookie> list = Arrays.asList(new DefaultCookie("x", "10"), new DefaultCookie("y", "20"));
            CookieEncoder.encode(buf, list);

            assertEquals("x=10; y=20", bufToString(buf));
        } finally {
            buf.free();
        }
    }

    @Test
    public void testByteBufCookieEncoderOnlyNameValue() {
        ByteBuf buf = ByteBufUtils.DEFAULT_ALLOCATOR.buffer();
        try {
            DefaultCookie c = new DefaultCookie("s", "v").setPath("/").setDomain("a.com").setHttpOnly(true);
            CookieEncoder.encode(buf, c);
            String encoded = bufToString(buf);

            assertEquals("s=v", encoded);
            assertFalse(encoded.contains("Path"));
        } finally {
            buf.free();
        }
    }
}
