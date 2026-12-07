/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public final class ResponseDateObservation {
    private final long startedNanos = System.nanoTime();
    private final long beforeMillis = System.currentTimeMillis();

    public void assertCurrentDate(List<String> values) {
        long afterMillis = System.currentTimeMillis();
        long elapsedNanos = System.nanoTime() - this.startedNanos;
        assertCurrentDate(values, this.beforeMillis, afterMillis, elapsedNanos);
    }

    static void assertCurrentDate(List<String> values, long before, long after, long elapsedNanos) {
        assertEquals(1, values.size(), "exactly one Date field");
        String value = values.get(0);
        assertTrue(value.matches("[A-Z][a-z]{2}, [0-9]{2} [A-Z][a-z]{2} [0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2} GMT"), value);
        long seconds = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toEpochSecond();

        assertTrue(elapsedNanos >= 0, "negative observation duration");
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(elapsedNanos);
        if (elapsedNanos % TimeUnit.MILLISECONDS.toNanos(1) != 0) {
            elapsedMillis++;
        }

        // A wall-clock adjustment can leave two disjoint windows for Date generation.
        boolean fromStart = inRange(seconds, before, before + elapsedMillis);
        boolean fromEnd = inRange(seconds, after - elapsedMillis, after);
        assertTrue(fromStart || fromEnd, value + ", before=" + before + ", after=" + after + ", elapsedNanos=" + elapsedNanos + ", seconds=" + seconds);
    }

    private static boolean inRange(long seconds, long firstMillis, long lastMillis) {
        return seconds >= Math.floorDiv(firstMillis, 1000) && seconds <= Math.floorDiv(lastMillis, 1000);
    }
}
