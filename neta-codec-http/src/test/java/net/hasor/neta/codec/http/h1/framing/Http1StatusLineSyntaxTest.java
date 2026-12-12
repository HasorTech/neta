/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.framing;
import net.hasor.neta.codec.http.FullHttpResponse;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http1StatusLineSyntaxTest extends Http1StartLineConformanceTestSupport {
    @Test
    public void statusCodesAreExactlyThreeDigitsWithoutOverflow() throws Throwable {
        for (String status : new String[] { "20", "0200", "2000", "4294967496", "18446744073709551816", "+200", "-200", "20a" }) {
            response("HTTP/1.0", status, "bad", 400);
            response("HTTP/1.1", status, "bad", 400);
        }
        for (String status : new String[] { "200", "299", "499", "599", "700", "999" }) {
            response("HTTP/1.1", status, "custom", 0);
        }
    }

    @Test
    public void invalidLowStatusesAreFinalServerErrors() throws Throwable {
        for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
            for (String status : new String[] { "000", "099" }) {
                String wire = version + " " + status + " From origin\r\nContent-Length: 3\r\n\r\nabc";
                verify(false, wire, 0, object -> {
                    FullHttpResponse response = assertInstanceOf(FullHttpResponse.class, object);
                    assertEquals(500, response.status().code());
                    assertTrue(response.status().isServerError());
                    assertEquals("From origin", response.reasonText());
                    assertEquals("abc", utf8(response.content()));
                }, true);
            }
        }
    }

    @Test
    public void reasonsPreserveOpaqueOctetsAndRejectControls() throws Throwable {
        for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
            for (String reason : new String[] { "", "OK", "custom\t phrase \u0080\u00ff", " trailing " }) {
                response(version, "200", reason, 0);
            }
            for (String reason : new String[] { "bad\0text", "bad\rtext", "bad\u000btext", "bad\u001ftext", "bad\u007ftext", "bad\r" }) {
                response(version, "200", reason, 400);
            }
        }
    }

    @Test
    public void responseSeparatorsUseTheStrictSingleSpacePolicy() throws Throwable {
        for (String line : new String[] { "HTTP/1.1  200 OK", "HTTP/1.1\t200 OK", "HTTP/1.1 200\tOK", " HTTP/1.1 200 OK" }) {
            verify(false, line + "\r\nContent-Length: 0\r\n\r\n", 400, null, true);
        }
    }

    @Test
    public void reasonlessResponseLineIsAcceptedWithoutTheSecondSpace() throws Throwable {
        // RFC 9112 Section 4: the reason phrase is optional, "HTTP/1.1 200\r\n" is valid.
        for (String line : new String[] { "HTTP/1.1 200", "HTTP/1.1 404", "HTTP/1.0 200" }) {
            verify(false, line + "\r\nContent-Length: 0\r\n\r\n", 0, object -> {
                FullHttpResponse response = assertInstanceOf(FullHttpResponse.class, object);
                assertEquals(Integer.parseInt(line.substring(line.length() - 3)), response.status().code());
                assertTrue(response.reasonText() == null || response.reasonText().isEmpty());
            }, true);
        }
    }
}
