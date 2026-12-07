/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.request;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpVersion;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class RequestHeaderSemanticsTest extends RequestHttpObjectTestSupport {
    @Test
    public void writerSuppliesOneDefaultProductWithoutChangingTheRequest() throws Exception {
        Request request = builder().build();
        verifyUserAgent(request, List.of("nhttp"));
        assertFalse(request.containsHeader(HttpHeaderNames.USER_AGENT));
    }

    @Test
    public void writerRespectsAnExplicitUserAgentOrOmission() throws Exception {
        verifyUserAgent(builder().header("uSeR-aGeNt", "Fixture/1.0").build(), List.of("Fixture/1.0"));
        verifyUserAgent(builder().header("uSeR-aGeNt", " \t").build(), List.of());
    }

    private static void verifyUserAgent(Request request, List<String> expected) throws Exception {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0)) {
            HttpObject[] objects = write(request, version);
            try {
                assertEquals(expected, headers(objects).getValues(HttpHeaderNames.USER_AGENT), version.toString());
            } finally {
                release(objects);
            }
        }
    }

    @Test
    public void replacementUsesTheFieldNameRatherThanItsSpelling() throws Exception {
        Request request = builder().header("X-Audit", "old").header("x-audit", "new").build();
        assertEquals(List.of("X-Audit"), new ArrayList<>(request.allHeaders().keySet()));
        assertEquals(List.of("new"), request.headers("X-AUDIT"));
        verifyValues(request, "x-audit", List.of("new"));
    }

    @Test
    public void mixedCaseAppendsKeepValueOrder() throws Exception {
        Request request = builder().addHeader("X-Order", "one").addHeader("x-order", "two").addHeader("X-Order", "three").build();
        verifyValues(request, "X-Order", List.of("one", "two", "three"));
        assertEquals(List.of("one", "two", "three"), request.headers("X-ORDER"));
    }

    @Test
    public void queryAndReplacementPreserveOriginalFieldOrder() {
        Request request = builder().header("X-First", "one").header("X-Second", "two").header("x-first", "new").build();
        assertTrue(request.containsHeader("X-FIRST"));
        assertEquals("new", request.header("x-FIRST"));
        assertEquals(List.of("X-First", "X-Second"), new ArrayList<>(request.allHeaders().keySet()));
        assertNull(request.header(null));
        assertFalse(request.containsHeader(null));
    }

    @Test
    public void cookieAndContentTypeUseTheSameHeaderStorage() throws Exception {
        Request request = builder().header("COOKIE", "first=1").cookie("second", "2").header("CONTENT-TYPE", "old/type").contentType("new/type").build();
        verifyValues(request, "Cookie", List.of("first=1; second=2"));
        verifyValues(request, "Content-Type", List.of("new/type"));
    }

    @Test
    public void builtRequestIsIndependentAndDeeplyImmutable() {
        Request.Builder builder = builder().addHeader("X-One", "first");
        Request first = builder.build();
        builder.addHeader("x-one", "second").header("X-Two", "third");

        assertEquals(List.of("first"), first.headers("x-one"));
        assertFalse(first.containsHeader("X-Two"));
        assertThrows(UnsupportedOperationException.class, () -> first.headers("X-One").add("changed"));
        assertThrows(UnsupportedOperationException.class, () -> first.allHeaders().put("X-Two", List.of("changed")));
    }

    @Test
    public void nonAsciiLookalikesAndPunctuationAreNotFieldAliases() {
        Request request = builder().header("X-Key", "ascii").header("X-\u212Aey", "invalid").header("X_Key", "underscore").build();
        assertEquals(3, request.allHeaders().size());
        assertEquals("ascii", request.header("x-key"));
        assertEquals("invalid", request.header("X-\u212Aey"));
        assertEquals("underscore", request.header("x_key"));
        assertNull(request.header("X-\u212Aey-other"));
    }

    @Test
    public void maxForwardsWritesAsciiDecimalWithoutChangingTheRequest() throws Exception {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0)) {
            for (String value : List.of("0", "0002", "18446744073709551616")) {
                String padded = "\t" + value + " ";
                Request request = builder().method(HttpMethod.OPTIONS).header("mAx-FoRwArDs", padded).build();
                HttpObject[] objects = write(request, version);
                try {
                    assertEquals(List.of(value), headers(objects).getValues(HttpHeaderNames.MAX_FORWARDS), version.toString());
                    assertEquals(List.of(padded), request.headers(HttpHeaderNames.MAX_FORWARDS));
                } finally {
                    release(objects);
                }
            }
        }

        verifyValues(builder().method(HttpMethod.OPTIONS).build(), HttpHeaderNames.MAX_FORWARDS, List.of());
    }

    @Test
    public void invalidMaxForwardsFailsBeforePreparingTheRequestBody() {
        ContentBody body = ContentBody.stream(() -> {
            throw new AssertionError("body was prepared before Max-Forwards validation");
        });
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0)) {
            for (String value : List.of("", "\t ", "-1", "+1", "1.0", "1, 2", "1 2", "\u0661")) {
                Request request = builder().method(HttpMethod.OPTIONS, body).header("mAx-FoRwArDs", value).build();
                IOException rejection = assertThrows(IOException.class, () -> release(write(request, version)), value);
                assertTrue(rejection.getMessage().contains("Max-Forwards"), rejection::getMessage);
            }

            Request repeated = builder().method(HttpMethod.OPTIONS, body).header("Max-Forwards", "1").addHeader("max-forwards", "2").build();
            assertThrows(IOException.class, () -> release(write(repeated, version)));
        }
    }

    @Test
    public void http10WriterRejectsMissingRangeAndWeakTagsBeforePreparingTheBody() {
        ContentBody body = ContentBody.stream(() -> {
            throw new AssertionError("body prepared for an invalid conditional request");
        });
        Request missingRange = builder().header("If-Range", "\"current\"").body(body).build();
        Request weakTag = builder().header("rAnGe", "bytes=0-1").header("if-range", "\tW/\"current\"").body(body).build();

        assertEquals("If-Range requires Range", assertThrows(IOException.class, () -> release(write(missingRange, HttpVersion.HTTP_1_0))).getMessage());
        assertTrue(assertThrows(IOException.class, () -> release(write(weakTag, HttpVersion.HTTP_1_0))).getMessage().contains("strong entity tag"));
    }

    @Test
    public void ifRangeValidationPrecedesPreparingTheRequestBody() {
        ContentBody body = ContentBody.stream(() -> {
            throw new AssertionError("body was prepared before If-Range grammar and singleton validation");
        });
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0)) {
            Request malformed = builder().header("Range", "bytes=0-1").header("If-Range", "garbage").body(body).build();
            Request repeated = builder().header("Range", "bytes=0-1").header("If-Range", "\"one\"").addHeader("if-range", "\"two\"").body(body).build();
            assertAll(() -> assertThrows(IOException.class, () -> release(write(malformed, version))), () -> assertThrows(IOException.class, () -> release(write(repeated, version))));
        }
    }

    @Test
    public void ifRangeSendsStrongTagsAndImfFixdatesWithoutRewritingThem() throws Exception {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0)) {
            for (String value : List.of("\"\"", "\"tag,hash\"", "Sun, 06 Nov 1994 08:49:37 GMT", "Sat, 31 Dec 2016 23:59:60 GMT")) {
                Request request = builder().header("Range", "bytes=0-1").header("If-Range", value).build();
                HttpObject[] objects = write(request, version);
                try {
                    assertEquals(List.of(value), headers(objects).getValues("If-Range"));
                } finally {
                    release(objects);
                }
            }
        }
    }

    @Test
    public void ifRangeRejectsMalformedAndObsoleteSenderDateSyntax() {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0)) {
            for (String value : List.of("Sun, 6 Nov 1994 08:49:37 GMT", "Sun, 06 Nov 1994 08:49:37 UTC", "Sun, 06 nov 1994 08:49:37 GMT", "Sun, 06 Nov 1994 08:49:37 gmt", "Sat, 31 Dec 2016 23:58:60 GMT", "Sun Nov  6 08:49:37 1994", "Sunday, 06-Nov-94 08:49:37 GMT")) {
                Request request = builder().header("Range", "bytes=0-1").header("If-Range", value).build();
                assertThrows(IOException.class, () -> release(write(request, version)), value);
            }
        }
    }

    @Test
    public void writerRejectsRefererComponentsBeforePreparingTheBody() {
        ContentBody body = ContentBody.stream(() -> {
            throw new AssertionError("body prepared for an invalid Referer");
        });
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0)) {
            for (String value : List.of("/before#private", "http://example.test/before#")) {
                Request request = builder().header("ReFeReR", value).body(body).build();
                assertEquals("Referer must not contain a fragment", assertThrows(IOException.class, () -> release(write(request, version))).getMessage());
            }
            for (String value : List.of("\tHtTp://marker@example.test/", "//marker@example.test/", "ftp://name@example.test/")) {
                Request request = builder().header("ReFeReR", value).body(body).build();
                assertEquals("Referer must not contain userinfo", assertThrows(IOException.class, () -> release(write(request, version))).getMessage());
            }
        }
    }

    @Test
    public void writerKeepsLegalRefererComponentsAndTheirEscaping() throws Exception {
        for (String value : List.of("about:blank", "../before%23hash?q=@query%40value", "?origin=https://example.test/@name", "//example.test/@path", "http://example.test/before")) {
            verifyValues(builder().header("ReFeReR", value).build(), "Referer", List.of(value));
        }
        for (String value : List.of("https://example.test/before", "https://[v1.a:b]:443/before?q=@query", "https://a%40example.test/before")) {
            Request request = new Request.Builder().url("https://example.test/").header("ReFeReR", value).build();
            verifyValues(request, "Referer", List.of(value));
        }
    }

    @Test
    public void writerOmitsSecureRefererForCleartextHttp() throws Exception {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0)) {
            for (String value : List.of("https://example.test/before", "\tHtTpS://example.test/before?q=@query%23part")) {
                Request request = builder().header("ReFeReR", value).header("X-Control", "kept").build();
                HttpObject[] objects = write(request, version);
                try {
                    assertFalse(headers(objects).containsHeader("Referer"));
                    assertEquals("kept", headers(objects).getString("X-Control"));
                } finally {
                    release(objects);
                }
                assertEquals(value, request.header("Referer"));
            }
        }
    }

    @Test
    public void writerRejectsMultipleRefererValuesRegardlessOfSpelling() {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0)) {
            for (String first : List.of("/one", "https://example.test/one")) {
                Request request = builder().addHeader("ReFeReR", first).addHeader("REFERER", "/two").build();
                assertThrows(IOException.class, () -> release(write(request, version)));
            }
        }
    }

    @Test
    public void writerPreservesEntityTagConditionsAndFieldOrder() throws Exception {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0)) {
            for (String field : List.of("If-Match", "If-None-Match")) {
                for (List<String> values : List.of(List.of("*"), List.of(""), List.of("\"a,b\", \tW/\"\"", "\"literal\\\""))) {
                    Request.Builder builder = builder();
                    values.forEach(value -> builder.addHeader(field, value));
                    HttpObject[] objects = write(builder.build(), version);
                    try {
                        assertEquals(values, headers(objects).getValues(field));
                    } finally {
                        release(objects);
                    }
                }
            }
        }
    }

    @Test
    public void writerRejectsInvalidApplicationEntityTagConditions() {
        for (HttpVersion version : List.of(HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0)) {
            for (String field : List.of("If-Match", "If-None-Match")) {
                for (List<String> values : List.of(List.of("*", "\"v\""), List.of("*", "*"), List.of("\"v\","), List.of(",\"v\""), List.of("\"v\", ,\"w\""), List.of("w/\"v\""), List.of("\"v\" \"w\""), List.of("\"x y\""), List.of("\"x", "y\""))) {
                    Request.Builder builder = builder();
                    values.forEach(value -> builder.addHeader(field, value));
                    assertThrows(IOException.class, () -> release(write(builder.build(), version)), values.toString());
                }
            }
        }
    }

    private Request.Builder builder() {
        return new Request.Builder().url("http://example.test/");
    }

    private void verifyValues(Request request, String name, List<String> expected) throws Exception {
        HttpObject[] objects = write(request);
        try {
            assertEquals(expected, headers(objects).getValues(name));
        } finally {
            release(objects);
        }
    }
}
