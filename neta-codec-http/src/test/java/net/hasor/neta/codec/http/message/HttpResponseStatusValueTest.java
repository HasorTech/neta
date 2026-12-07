/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.message;
import net.hasor.neta.codec.http.DefaultHttpResponse;
import net.hasor.neta.codec.http.HttpStatus;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpResponseStatusValueTest {
    @Test
    public void rawConstructorsRejectEmptyVersionAndStatus() {
        for (String missing : new String[] { null, "" }) {
            assertThrows(IllegalArgumentException.class, () -> new DefaultHttpResponse(missing, "200", "OK"));
            assertThrows(IllegalArgumentException.class, () -> new DefaultHttpResponse("HTTP/1.1", missing, "OK"));
        }
    }

    @Test
    public void textualStatusesCannotAliasThroughLeadingZerosOrIntegerOverflow() {
        for (String code : new String[] { "0200", "000200", "4294967496", "0000000000000000200", "20", "00", "000", "099", "+200", "-200", " 200", "200 ", "2a0", "\u066200" }) {
            assertThrows(IllegalArgumentException.class, () -> HttpStatus.valueOf(code, "OK"), code);
            assertThrows(IllegalArgumentException.class, () -> new DefaultHttpResponse("HTTP/1.1", code, "OK"), code);
        }
    }

    @Test
    public void statusValueRangeRetainsNonWireDiagnosticValues() {
        for (int code = 100; code <= 999; code++) {
            HttpStatus value = HttpStatus.valueOf(Integer.toString(code), "custom");
            assertEquals(code, value.code());
            assertEquals("custom", value.reasonPhrase());
        }
        for (int code : new int[] { Integer.MIN_VALUE, -1, 0, 99, 1000, Integer.MAX_VALUE }) {
            assertThrows(IllegalArgumentException.class, () -> HttpStatus.valueOf(code));
        }

        assertSame(HttpStatus.OK, HttpStatus.valueOf("200", "OK"));
    }

    @Test
    public void longDecimalStatusCannotOverflowIntoAKnownStatus() {
        assertThrows(IllegalArgumentException.class, () -> HttpStatus.valueOf("4294967496", "OK"));
    }
}
