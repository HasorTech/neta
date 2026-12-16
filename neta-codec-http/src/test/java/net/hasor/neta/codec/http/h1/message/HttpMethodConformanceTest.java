/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
import net.hasor.neta.codec.http.HttpBadRequestException;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpUriUtils;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpMethodConformanceTest {
    @Test
    public void methodLookupIsCaseSensitiveForBothTextRepresentations() {
        for (String name : new String[] { "get", "head", "connect", "Get", "X-Custom" }) {
            assertEquals(name, HttpMethod.valueOf(name).name());
            assertEquals(name, HttpMethod.valueOf(new StringBuilder(name)).name());
            assertEquals(new HttpMethod(name), HttpMethod.valueOf(name));
        }

        assertNotEquals(HttpMethod.HEAD, HttpMethod.valueOf("head"));
        assertNotEquals(HttpMethod.CONNECT, HttpMethod.valueOf("connect"));
        assertNotEquals(HttpMethod.GET, HttpMethod.valueOf("gEt"));
        assertNotEquals(HttpMethod.CONNECT, HttpMethod.valueOf("CoNnEcT"));
    }

    @Test
    public void canonicalMethodsStillReuseConstants() {
        for (HttpMethod method : new HttpMethod[] { HttpMethod.GET, HttpMethod.HEAD, HttpMethod.POST, HttpMethod.PUT, HttpMethod.DELETE, HttpMethod.CONNECT, HttpMethod.OPTIONS, HttpMethod.TRACE, HttpMethod.PATCH }) {
            assertSame(method, HttpMethod.valueOf(method.name()));
            assertSame(method, HttpMethod.valueOf(new StringBuilder(method.name())));
        }
    }

    @Test
    public void requestTargetRulesFollowMethodValueAndCase() {
        HttpUriUtils.validateHttp1RequestTarget("example.test:443", new HttpMethod("CONNECT"));
        assertThrows(HttpBadRequestException.class, () -> HttpUriUtils.validateHttp1RequestTarget("/", new HttpMethod("CONNECT")));
        HttpUriUtils.validateHttp1RequestTarget("*", new HttpMethod("OPTIONS"));
        assertThrows(HttpBadRequestException.class, () -> HttpUriUtils.validateHttp1RequestTarget("*", new HttpMethod("options")));
    }

    @Test
    public void methodNamesMustBeNonemptyAsciiTokens() {
        for (String name : new String[] { "", " GET", "GET ", "G ET", "GET\t", "GET\r\n", "G/ET", "G:ET", "G(ET)", "G\u0080ET", "G\u0100ET" }) {
            assertThrows(IllegalArgumentException.class, () -> new HttpMethod(name), name);
            assertThrows(IllegalArgumentException.class, () -> HttpMethod.valueOf(name), name);
            assertThrows(IllegalArgumentException.class, () -> HttpMethod.valueOf(new StringBuilder(name)), name);
        }

        assertThrows(IllegalArgumentException.class, () -> new HttpMethod(null));
        assertThrows(IllegalArgumentException.class, () -> HttpMethod.valueOf(null));
        assertEquals("X!#$%&'*+-.^_`|~09", HttpMethod.valueOf("X!#$%&'*+-.^_`|~09").name());
    }
}
