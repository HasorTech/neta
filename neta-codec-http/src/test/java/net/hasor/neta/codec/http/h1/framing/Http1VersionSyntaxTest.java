/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.framing;
import net.hasor.neta.codec.http.HttpRequest;
import net.hasor.neta.codec.http.HttpResponse;
import net.hasor.neta.codec.http.HttpVersion;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

public class Http1VersionSyntaxTest extends Http1StartLineConformanceTestSupport {
    @Test
    public void malformedVersionsCannotBeNormalizedIntoHttp() throws Throwable {
        for (String version : new String[] { "http/1.1", "HtTp/1.0", "OTHER/1.1", "HTTP/+1.1", "HTTP/1.+1", "HTTP/1.-1", "HTTP/1", "HTTP/1.1\0", "HTTP/.1", "HTTP/1.", "HTTP/01..1", "HTTP/01.0a", "HTTP/01.01.0", "HTTP/1.9999999999999999999x" }) {
            request("GET", "/", version, 400);
            response(version, "200", "OK", 400);
        }
    }

    @Test
    public void historicalVersionComponentsAreNumericByDefault() throws Throwable {
        for (String version : new String[] { "HTTP/01.0", "HTTP/1.00", "HTTP/0001.000", "HTTP/01.1", "HTTP/1.01", "HTTP/1.10", "HTTP/0001.0017" }) {
            request("GET", "/", version, 0);
            response(version, "200", "OK", 0);
        }
    }

    @Test
    public void historicalVersionsRetainTheirNormalizedFramingRules() throws Throwable {
        for (String version : new String[] { "HTTP/01.00", "HTTP/0001.000" }) {
            verify(true, "GET / " + version + "\r\n\r\n", 0, value -> assertSame(HttpVersion.HTTP_1_0, ((HttpRequest) value).protocolVersion()), true);
            verify(true, "POST / " + version + "\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n", 400, null, true);
        }
        for (String version : new String[] { "HTTP/01.01", "HTTP/0001.0010" }) {
            verify(true, "GET / " + version + "\r\n\r\n", 400, null, true);
            verify(true, "GET / " + version + "\r\nHost: example.test\r\nX-Fold: a\r\n b\r\n\r\n", 400, null, true);
        }
    }

    @Test
    public void historicalVersionNumbersCannotOverflow() throws Throwable {
        for (String version : new String[] { "HTTP/" + "0".repeat(256) + "1.000", "HTTP/1." + "9".repeat(256) }) {
            HttpVersion expected = version.endsWith(".000") ? HttpVersion.HTTP_1_0 : HttpVersion.HTTP_1_1;
            verify(true, requestWire("GET", "/", version), 0, value -> assertSame(expected, ((HttpRequest) value).protocolVersion()), false);
            verify(false, version + " 299 custom\r\nContent-Length: 0\r\n\r\n", 0, value -> {
                assertSame(expected, ((HttpResponse) value).protocolVersion());
                assertEquals(299, ((HttpResponse) value).status().code());
                assertEquals("custom", ((HttpResponse) value).reasonText());
            }, false);
        }
        for (String version : new String[] { "HTTP/4294967297.0", "HTTP/" + "9".repeat(256) + ".1" }) {
            verify(true, requestWire("GET", "/", version), 505, null, false);
            verify(false, version + " 200 OK\r\nContent-Length: 0\r\n\r\n", 505, null, false);
        }
    }

    @Test
    public void unsupportedMajorVersionsCannotSelectBinaryHttpInsideAnHttp1Decoder() throws Throwable {
        for (String version : new String[] { "HTTP/0.9", "HTTP/2.0", "HTTP/3.0", "HTTP/9.9", "HTTP/02.00", "HTTP/10.1" }) {
            request("GET", "/", version, 505);
            response(version, "200", "OK", 505);
        }
    }

    @Test
    public void higherMinorVersionsUseHttp11Rules() throws Throwable {
        for (String version : new String[] { "HTTP/1.2", "HTTP/1.9" }) {
            request("GET", "/", version, 0);
            response(version, "200", "OK", 0);

            verify(true, "GET / " + version + "\r\nContent-Length: 0\r\n\r\n", 400, null, true);
            verify(true, "GET / " + version + "\r\nHost: example.test\r\nX-Fold: a\r\n b\r\n\r\n", 400, null, true);
        }
    }
}
