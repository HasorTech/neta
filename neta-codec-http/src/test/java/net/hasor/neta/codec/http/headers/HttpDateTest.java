/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.headers;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class HttpDateTest {
    @Test
    void instantUsesUtcSecondsAndRequiresAFourDigitYear() {
        HttpDate date = HttpDate.from(Instant.parse("1994-11-06T08:49:37.999999999Z"));
        assertEquals("Sun, 06 Nov 1994 08:49:37 GMT", date.formatImfFixdate());
        assertEquals("Sun, 06 Nov 1994 08:49:37 GMT", HttpDate.parse(date.formatImfFixdate()).formatImfFixdate());
        assertThrows(DateTimeException.class, () -> HttpDate.from(Instant.parse("+10000-01-01T00:00:00Z")));
    }

    @ParameterizedTest
    @ValueSource(strings = { "Sun, 06 Nov 1994 08:49:37 GMT", "Sunday, 06-Nov-94 08:49:37 GMT", "Sun Nov  6 08:49:37 1994" })
    void acceptsAllHttpDateFormatsAndEmitsImfFixdate(String value) {
        HttpDate date = HttpDate.parse(value, LocalDateTime.of(2076, 11, 29, 12, 0));
        assertNotNull(date, value);
        assertEquals("Sun, 06 Nov 1994 08:49:37 GMT", date.formatImfFixdate());
    }

    @Test
    void rfc850UsesTheEntireTimestampAtTheFiftyYearBoundary() {
        LocalDateTime limit = LocalDateTime.of(2076, 11, 29, 12, 0);
        assertEquals("Sun, 29 Nov 2076 11:59:59 GMT", HttpDate.parse("Sunday, 29-Nov-76 11:59:59 GMT", limit).formatImfFixdate());
        assertEquals("Sun, 29 Nov 2076 12:00:00 GMT", HttpDate.parse("Sunday, 29-Nov-76 12:00:00 GMT", limit).formatImfFixdate());
        assertEquals("Mon, 29 Nov 1976 12:00:01 GMT", HttpDate.parse("Monday, 29-Nov-76 12:00:01 GMT", limit).formatImfFixdate());
    }

    @Test
    void rfc850FindsThePreviousYearWithThoseDigitsAcrossACentury() {
        LocalDateTime limit = LocalDateTime.of(2100, 1, 1, 0, 0);
        assertEquals("Thu, 31 Dec 2099 00:00:00 GMT", HttpDate.parse("Thursday, 31-Dec-99 00:00:00 GMT", limit).formatImfFixdate());
        assertEquals("Fri, 01 Jan 2100 00:00:00 GMT", HttpDate.parse("Friday, 01-Jan-00 00:00:00 GMT", limit).formatImfFixdate());
        assertEquals("Sat, 01 Jan 2000 00:00:01 GMT", HttpDate.parse("Saturday, 01-Jan-00 00:00:01 GMT", limit).formatImfFixdate());
    }

    @Test
    void wireDatesRejectExtraInternalSpacesAndIncorrectWeekday() {
        assertNull(HttpDate.parse("Sun,  06 Nov 1994 08:49:37 GMT"));
        assertNull(HttpDate.parse("Sat, 06 Nov 1994 08:49:37 GMT"));
        assertNull(HttpDate.parse("Sun, 06 nov 1994 08:49:37 GMT"));
    }
}
