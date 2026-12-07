/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.cookie;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class ServerCookieEncoderTest extends CookieTestSupport {
    @Test
    public void testServerCookieEncoderMinimal() {
        Cookie c = new DefaultCookie("k", "v");

        assertEquals("k=v", ServerCookieEncoder.encode(c));
    }

    @Test
    public void testServerCookieEncoderWithAllAttributes() {
        DefaultCookie c = new DefaultCookie("session", "abc")//
                .setDomain("example.com")//
                .setPath("/")            //
                .setMaxAge(3600)         //
                .setExpires("Mon, 01 Jan 2099 00:00:00 GMT")//
                .setSecure(true)  //
                .setHttpOnly(true)//
                .setSameSite("Lax");
        String encoded = ServerCookieEncoder.encode(c);

        assertEquals("session=abc; Domain=example.com; Path=/; Max-Age=3600; Expires=Mon, 01 Jan 2099 00:00:00 GMT; Secure; HttpOnly; SameSite=Lax", encoded);
    }

    @Test
    public void testServerCookieEncoderSecureOnly() {
        DefaultCookie c = new DefaultCookie("k", "v").setSecure(true);
        String encoded = ServerCookieEncoder.encode(c);

        assertEquals("k=v; Secure", encoded);
    }

    @Test
    public void testServerCookieEncoderHttpOnlyOnly() {
        DefaultCookie c = new DefaultCookie("k", "v").setHttpOnly(true);
        String encoded = ServerCookieEncoder.encode(c);

        assertEquals("k=v; HttpOnly", encoded);
    }

    @Test
    public void testServerCookieEncoderMaxAgeZero() {
        DefaultCookie c = new DefaultCookie("old", "gone").setMaxAge(0);
        String encoded = ServerCookieEncoder.encode(c);

        assertTrue(encoded.contains("Max-Age=0"));
    }

    @Test
    public void testServerCookieEncoderMaxAgeUndefinedNotIncluded() {
        DefaultCookie c = new DefaultCookie("k", "v");

        assertFalse(ServerCookieEncoder.encode(c).contains("Max-Age"));
    }

    @Test
    public void testServerCookieEncoderNullThrows() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            ServerCookieEncoder.encode(null);
        });
    }

    @Test
    public void testServerCookieEncoderDomainOnly() {
        DefaultCookie c = new DefaultCookie("k", "v").setDomain("sub.example.com");

        assertTrue(ServerCookieEncoder.encode(c).contains("Domain=sub.example.com"));
    }

    @Test
    public void testServerCookieEncoderPathOnly() {
        DefaultCookie c = new DefaultCookie("k", "v").setPath("/admin");

        assertTrue(ServerCookieEncoder.encode(c).contains("Path=/admin"));
    }

    @Test
    public void testServerCookieEncoderSameSiteStrict() {
        DefaultCookie c = new DefaultCookie("k", "v").setSameSite("Strict");

        assertTrue(ServerCookieEncoder.encode(c).contains("SameSite=Strict"));
    }

    @Test
    public void testByteBufServerCookieEncoderMinimal() {
        ByteBuf buf = ByteBufUtils.DEFAULT_ALLOCATOR.buffer();
        try {
            ServerCookieEncoder.encode(buf, new DefaultCookie("k", "v"));

            assertEquals("k=v", bufToString(buf));
        } finally {
            buf.free();
        }
    }

    @Test
    public void testByteBufServerCookieEncoderWithAllAttributes() {
        ByteBuf buf = ByteBufUtils.DEFAULT_ALLOCATOR.buffer();
        try {
            DefaultCookie c = new DefaultCookie("session", "abc").setDomain("example.com").setPath("/").setMaxAge(3600).setExpires("Mon, 01 Jan 2099 00:00:00 GMT").setSecure(true).setHttpOnly(true).setSameSite("Lax");
            ServerCookieEncoder.encode(buf, c);

            assertEquals("session=abc; Domain=example.com; Path=/; Max-Age=3600; Expires=Mon, 01 Jan 2099 00:00:00 GMT; Secure; HttpOnly; SameSite=Lax", bufToString(buf));
        } finally {
            buf.free();
        }
    }

    @Test
    public void testByteBufServerCookieEncoderSecureOnly() {
        ByteBuf buf = ByteBufUtils.DEFAULT_ALLOCATOR.buffer();
        try {
            ServerCookieEncoder.encode(buf, new DefaultCookie("k", "v").setSecure(true));

            assertEquals("k=v; Secure", bufToString(buf));
        } finally {
            buf.free();
        }
    }

    @Test
    public void testByteBufServerCookieEncoderMaxAgeZero() {
        ByteBuf buf = ByteBufUtils.DEFAULT_ALLOCATOR.buffer();
        try {
            ServerCookieEncoder.encode(buf, new DefaultCookie("old", "gone").setMaxAge(0));

            assertTrue(bufToString(buf).contains("Max-Age=0"));
        } finally {
            buf.free();
        }
    }
}
