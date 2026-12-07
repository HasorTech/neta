/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.framing;
import net.hasor.neta.codec.http.HttpRequest;
import net.hasor.neta.codec.http.HttpResponse;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class Http1StartLineSizeTest extends Http1StartLineConformanceTestSupport {
    @Test
    public void defaultsAcceptEightThousandOctetStartLinesAndRemainBounded() throws Throwable {
        for (int length : new int[] { 8000, 8192, 8193 }) {
            String target = "/" + "x".repeat(length - "GET / HTTP/1.1".length());
            String wire = requestWire("GET", target, "HTTP/1.1");
            verify(true, wire, length > 8192 ? 414 : 0, o -> assertEquals(target, ((HttpRequest) o).uri()), false);
            String reason = "x".repeat(length - "HTTP/1.1 200 ".length());
            verify(false, "HTTP/1.1 200 " + reason + "\r\nContent-Length: 0\r\n\r\n", length > 8192 ? 414 : 0, o -> assertEquals(reason, ((HttpResponse) o).reasonText()), false);
        }
    }
}
