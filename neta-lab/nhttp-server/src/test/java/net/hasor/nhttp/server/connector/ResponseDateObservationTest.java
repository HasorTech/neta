/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class ResponseDateObservationTest {
    private static final DateTimeFormatter FORMAT = DateTimeFormatter.ofPattern("EEE, dd MMM uuuu HH:mm:ss 'GMT'", Locale.US).withZone(ZoneOffset.UTC);

    @Test
    public void ordinaryExchangeKeepsItsMeasuredSecondBounds() {
        assertDate(10, 10950, 11050, 100);
        assertDate(11, 10950, 11050, 100);
        rejectDate(9, 10950, 11050, 100);
        rejectDate(12, 10950, 11050, 100);
    }

    @Test
    public void rollbackAcrossSecondBoundaryAcceptsEitherClockSegment() {
        assertDate(1791311330L, 1791311329996L, 1791311328154L, 163);
        assertDate(1791311328L, 1791311329996L, 1791311328154L, 163);
        rejectDate(1791311326L, 1791311329996L, 1791311328154L, 163);
        rejectDate(1791311331L, 1791311329996L, 1791311328154L, 163);
    }

    @Test
    public void forwardStepAcceptsEitherClockSegmentButNotUnobservedGap() {
        assertDate(10, 10950, 20050, 100);
        assertDate(11, 10950, 20050, 100);
        assertDate(19, 10950, 20050, 100);
        assertDate(20, 10950, 20050, 100);
        rejectDate(15, 10950, 20050, 100);
        rejectDate(9, 10950, 20050, 100);
        rejectDate(21, 10950, 20050, 100);
    }

    @Test
    public void rollbackDoesNotAcceptArbitraryDatesBetweenEndpoints() {
        assertDate(20, 20000, 10100, 100);
        assertDate(10, 20000, 10100, 100);
        rejectDate(15, 20000, 10100, 100);
    }

    @Test
    public void subMillisecondDurationIncludesPossibleSecondBoundary() {
        ResponseDateObservation.assertCurrentDate(date(2), 1999, 1999, 1);
        assertThrows(AssertionError.class, () -> ResponseDateObservation.assertCurrentDate(date(2), 1999, 1999, 0));
    }

    @Test
    public void duplicateMissingMalformedAndNonGmtDatesRemainInvalid() {
        assertThrows(AssertionError.class, () -> ResponseDateObservation.assertCurrentDate(List.of(), 10000, 10000, 0));
        String valid = date(10).get(0);
        assertThrows(AssertionError.class, () -> ResponseDateObservation.assertCurrentDate(List.of(valid, valid), 10000, 10000, 0));
        for (String invalid : List.of("Thu, 1 Jan 1970 00:00:10 GMT", "Thu, 01 Jan 1970 00:00:10 UTC", "not-a-date")) {
            assertThrows(AssertionError.class, () -> ResponseDateObservation.assertCurrentDate(List.of(invalid), 10000, 10000, 0));
        }
    }

    @Test
    public void negativeEpochUsesFloorSeconds() {
        assertDate(-1, -500, -400, 100);
        rejectDate(0, -500, -400, 100);
    }

    private static void assertDate(long seconds, long before, long after, long elapsedMillis) {
        ResponseDateObservation.assertCurrentDate(date(seconds), before, after, TimeUnit.MILLISECONDS.toNanos(elapsedMillis));
    }

    private static void rejectDate(long seconds, long before, long after, long elapsedMillis) {
        assertThrows(AssertionError.class, () -> assertDate(seconds, before, after, elapsedMillis));
    }

    private static List<String> date(long seconds) {
        return List.of(FORMAT.format(Instant.ofEpochSecond(seconds)));
    }
}
