/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.cookie;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class CookieDecoderTest extends CookieTestSupport {
    @Test
    public void testCookieDecoderSingleCookie() {
        List<Cookie> cookies = CookieDecoder.decode("session=abc123");

        assertEquals(1, cookies.size());
        assertEquals("session", cookies.get(0).name());
        assertEquals("abc123", cookies.get(0).value());
    }

    @Test
    public void testCookieDecoderMultipleCookies() {
        List<Cookie> cookies = CookieDecoder.decode("a=1; b=2; c=3");

        assertEquals(3, cookies.size());
        assertEquals("a", cookies.get(0).name());
        assertEquals("1", cookies.get(0).value());
        assertEquals("b", cookies.get(1).name());
        assertEquals("2", cookies.get(1).value());
        assertEquals("c", cookies.get(2).name());
        assertEquals("3", cookies.get(2).value());
    }

    @Test
    public void testCookieDecoderPreservesDuplicateNames() {
        List<Cookie> cookies = CookieDecoder.decode("sid=old; sid=new; theme=dark");

        assertEquals(3, cookies.size());
        assertEquals("sid", cookies.get(0).name());
        assertEquals("old", cookies.get(0).value());
        assertEquals("sid", cookies.get(1).name());
        assertEquals("new", cookies.get(1).value());
        assertEquals("theme", cookies.get(2).name());
        assertEquals("dark", cookies.get(2).value());
    }

    @Test
    public void testCookieDecoderNullReturnsEmpty() {
        List<Cookie> cookies = CookieDecoder.decode((String) null);

        assertTrue(cookies.isEmpty());
    }

    @Test
    public void testCookieDecoderEmptyStringReturnsEmpty() {
        List<Cookie> cookies = CookieDecoder.decode("");

        assertTrue(cookies.isEmpty());
    }

    @Test
    public void testCookieDecoderQuotedValue() {
        List<Cookie> cookies = CookieDecoder.decode("token=\"bearer-xyz\"");

        assertEquals(1, cookies.size());
        assertEquals("bearer-xyz", cookies.get(0).value());
    }

    @Test
    public void testCookieDecoderEmptyValue() {
        List<Cookie> cookies = CookieDecoder.decode("key=");

        assertEquals(1, cookies.size());
        assertEquals("key", cookies.get(0).name());
        assertEquals("", cookies.get(0).value());
    }

    @Test
    public void testCookieDecoderMalformedTokenSkipped() {
        // No '=' means it cannot be parsed as a valid cookie
        List<Cookie> cookies = CookieDecoder.decode("noequals; valid=ok");

        assertEquals(1, cookies.size());
        assertEquals("valid", cookies.get(0).name());
        assertEquals("ok", cookies.get(0).value());
    }

    @Test
    public void testCookieDecoderValueWithEquals() {
        // Value that itself contains '=' (e.g. a Base64 string)
        List<Cookie> cookies = CookieDecoder.decode("data=abc==");
        assertEquals(1, cookies.size());
        assertEquals("data", cookies.get(0).name());
        assertEquals("abc==", cookies.get(0).value());
    }

    @Test
    public void testCookieDecoderIncompleteTrailingTokenIsIgnored() {
        List<Cookie> cookies = CookieDecoder.decode("a=1; sess");

        assertEquals(1, cookies.size());
        assertEquals("a", cookies.get(0).name());
        assertEquals("1", cookies.get(0).value());
    }

    @Test
    public void testCookieDecoderIncompleteQuotedTrailingTokenIsIgnored() {
        List<Cookie> cookies = CookieDecoder.decode("a=1; token=\"bearer-xyz");

        assertEquals(1, cookies.size());
        assertEquals("a", cookies.get(0).name());
        assertEquals("1", cookies.get(0).value());
    }

    @Test
    public void testCookieDecoderTrimsWhitespace() {
        List<Cookie> cookies = CookieDecoder.decode("  x = hello  ;  y = world  ");

        assertEquals(2, cookies.size());
        assertEquals("x", cookies.get(0).name());
        assertEquals("hello", cookies.get(0).value());
        assertEquals("y", cookies.get(1).name());
        assertEquals("world", cookies.get(1).value());
    }

    @Test
    public void testCookieDecoderResultIsUnmodifiable() {
        List<Cookie> cookies = CookieDecoder.decode("k=v");
        try {
            cookies.add(new DefaultCookie("x", "y"));
            fail("expected UnsupportedOperationException");
        } catch (UnsupportedOperationException e) {
            // expected
        }
    }

    @Test
    public void testByteBufCookieDecoderSingleCookie() {
        ByteBuf input = toBuf("session=abc123");
        List<Cookie> cookies;
        try {
            cookies = CookieDecoder.decode(input);
        } finally {
            input.release();
        }

        assertEquals(1, cookies.size());
        assertEquals("session", cookies.get(0).name());
        assertEquals("abc123", cookies.get(0).value());
    }

    @Test
    public void testByteBufCookieDecoderMultipleCookies() {
        ByteBuf input = toBuf("a=1; b=2; c=3");
        List<Cookie> cookies;
        try {
            cookies = CookieDecoder.decode(input);
        } finally {
            input.release();
        }

        assertEquals(3, cookies.size());
        assertEquals("a", cookies.get(0).name());
        assertEquals("1", cookies.get(0).value());
        assertEquals("b", cookies.get(1).name());
        assertEquals("2", cookies.get(1).value());
        assertEquals("c", cookies.get(2).name());
        assertEquals("3", cookies.get(2).value());
    }

    @Test
    public void testByteBufCookieDecoderNullReturnsEmpty() {
        assertTrue(CookieDecoder.decode((ByteBuf) null).isEmpty());
    }

    @Test
    public void testByteBufCookieDecoderQuotedValue() {
        ByteBuf input = toBuf("token=\"bearer-xyz\"");
        List<Cookie> cookies;
        try {
            cookies = CookieDecoder.decode(input);
        } finally {
            input.release();
        }

        assertEquals(1, cookies.size());
        assertEquals("bearer-xyz", cookies.get(0).value());
    }

    @Test
    public void testByteBufCookieDecoderEmptyValue() {
        ByteBuf input = toBuf("key=");
        List<Cookie> cookies;
        try {
            cookies = CookieDecoder.decode(input);
        } finally {
            input.release();
        }

        assertEquals(1, cookies.size());
        assertEquals("key", cookies.get(0).name());
        assertEquals("", cookies.get(0).value());
    }

    @Test
    public void testByteBufCookieDecoderMalformedTokenSkipped() {
        ByteBuf input = toBuf("noequals; valid=ok");
        List<Cookie> cookies;
        try {
            cookies = CookieDecoder.decode(input);
        } finally {
            input.release();
        }

        assertEquals(1, cookies.size());
        assertEquals("valid", cookies.get(0).name());
    }

    @Test
    public void testByteBufCookieDecoderIncompleteTrailingTokenIsIgnored() {
        ByteBuf input = toBuf("a=1; sess");
        List<Cookie> cookies;
        try {
            cookies = CookieDecoder.decode(input);
        } finally {
            input.release();
        }

        assertEquals(1, cookies.size());
        assertEquals("a", cookies.get(0).name());
        assertEquals("1", cookies.get(0).value());
    }

    @Test
    public void testByteBufCookieDecoderIncompleteQuotedTrailingTokenIsIgnored() {
        ByteBuf input = toBuf("a=1; token=\"bearer-xyz");
        List<Cookie> cookies;
        try {
            cookies = CookieDecoder.decode(input);
        } finally {
            input.release();
        }

        assertEquals(1, cookies.size());
        assertEquals("a", cookies.get(0).name());
        assertEquals("1", cookies.get(0).value());
    }

    @Test
    public void testByteBufCookieDecoderTrimsWhitespace() {
        ByteBuf input = toBuf("  x = hello  ;  y = world  ");
        List<Cookie> cookies;
        try {
            cookies = CookieDecoder.decode(input);
        } finally {
            input.release();
        }

        assertEquals(2, cookies.size());
        assertEquals("x", cookies.get(0).name());
        assertEquals("hello", cookies.get(0).value());
        assertEquals("y", cookies.get(1).name());
        assertEquals("world", cookies.get(1).value());
    }

    @Test
    public void testByteBufCookieDecoderDirectlyResolvesFields() {
        ByteBuf buf = toBuf("session=abc123");
        DefaultCookie cookie = (DefaultCookie) CookieDecoder.decode(buf).get(0);
        assertTrue(cookie.isResolved());

        buf.free();

        assertEquals("session", cookie.name());
        assertEquals("abc123", cookie.value());
        assertTrue(cookie.isResolved());
    }
}
