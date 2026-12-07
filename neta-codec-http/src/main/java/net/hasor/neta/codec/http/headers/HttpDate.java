/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.headers;
import java.text.ParsePosition;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.util.Locale;
import net.hasor.cobble.StringUtils;

/** An HTTP date with enough precision to distinguish a leap second from its predecessor. */
public final class HttpDate {
    private static final DateTimeFormatter IMF_FIXDATE  = new DateTimeFormatterBuilder().appendPattern("EEE, dd MMM ").appendValue(ChronoField.YEAR, 4).appendPattern(" HH:mm:ss 'GMT'").toFormatter(Locale.US);
    private static final DateTimeFormatter RFC850_DATE  = new DateTimeFormatterBuilder().appendPattern("EEEE, dd-MMM-").appendValue(ChronoField.YEAR, 2).appendPattern(" HH:mm:ss 'GMT'").toFormatter(Locale.US);
    private static final DateTimeFormatter ASCTIME_DATE = new DateTimeFormatterBuilder().appendPattern("EEE MMM ").padNext(2).appendValue(ChronoField.DAY_OF_MONTH).appendPattern(" HH:mm:ss ").appendValue(ChronoField.YEAR, 4).toFormatter(Locale.US);

    private final LocalDateTime time;
    private final boolean       leapSecond;

    private HttpDate(LocalDateTime time, boolean leapSecond) {
        this.time = time;
        this.leapSecond = leapSecond;
    }

    /**
     * Creates an HTTP date from an instant, using UTC and discarding subsecond precision.
     * @throws DateTimeException if the UTC year cannot be represented as four digits
     */
    public static HttpDate from(Instant instant) {
        LocalDateTime utc = LocalDateTime.ofInstant(instant, ZoneOffset.UTC);
        if (utc.getYear() < 0 || utc.getYear() > 9999) {
            throw new DateTimeException("HTTP-date requires a four-digit year");
        }
        return new HttpDate(utc.withNano(0), false);
    }

    /** Parses the IMF-fixdate format required for HTTP senders, returning null for an invalid value. */
    public static HttpDate parseImfFixdate(String value) {
        String field = StringUtils.strip(value, " \t");
        return field == null ? null : parseDate(field, IMF_FIXDATE, null);
    }

    /** Parses any of the three HTTP-date formats, returning null for an invalid value. */
    public static HttpDate parse(String value) {
        return parse(StringUtils.strip(value, " \t"), null);
    }

    /** Formats this date for HTTP senders, preserving a leap second when present. */
    public String formatImfFixdate() {
        String value = IMF_FIXDATE.format(this.time);
        if (this.leapSecond) {
            return value.substring(0, value.lastIndexOf(':') + 1) + "60 GMT";
        }
        return value;
    }

    /** Compares this date with another HTTP date in UTC. */
    public boolean isAfter(HttpDate other) {
        int order = this.time.compareTo(other.time);
        return order > 0 || order == 0 && this.leapSecond && !other.leapSecond;
    }

    /** Compares two valid HTTP dates using the same reference year and leap-second semantics. */
    public static boolean sameInstant(String first, String second) {
        LocalDateTime yearLimit = LocalDateTime.now(ZoneOffset.UTC).plusYears(50);
        HttpDate left = parse(StringUtils.strip(first, " \t"), yearLimit);
        if (left == null) {
            return false;
        }

        HttpDate right = parse(StringUtils.strip(second, " \t"), yearLimit);
        return right != null && left.leapSecond == right.leapSecond && left.time.equals(right.time);
    }

    static HttpDate parse(String value, LocalDateTime yearLimit) {
        if (value == null) {
            return null;
        }

        int comma = value.indexOf(',');
        DateTimeFormatter format = comma == 3 ? IMF_FIXDATE : comma < 0 ? ASCTIME_DATE : RFC850_DATE;
        LocalDateTime limit = format == RFC850_DATE && yearLimit == null ? LocalDateTime.now(ZoneOffset.UTC).plusYears(50) : yearLimit;
        return parseDate(value, format, limit);
    }

    private static HttpDate parseDate(String value, DateTimeFormatter format, LocalDateTime yearLimit) {
        ParsePosition position = new ParsePosition(0);
        TemporalAccessor fields = format.parseUnresolved(value, position);
        if (fields == null || position.getIndex() != value.length()) {
            return null;
        }

        try {
            int hour = fields.get(ChronoField.HOUR_OF_DAY);
            int minute = fields.get(ChronoField.MINUTE_OF_HOUR);
            int second = (int) fields.getLong(ChronoField.SECOND_OF_MINUTE);
            boolean leapSecond = second == 60;
            if (leapSecond && (hour != 23 || minute != 59)) {
                return null;
            }

            // Java time does not represent :60. Keep the leap-second bit for exact comparison.
            LocalTime time = LocalTime.of(hour, minute, leapSecond ? 59 : second);
            MonthDay day = MonthDay.of(fields.get(ChronoField.MONTH_OF_YEAR), fields.get(ChronoField.DAY_OF_MONTH));
            int year = fields.get(ChronoField.YEAR);
            if (format == RFC850_DATE) {
                year = resolveYear(year, day, time, leapSecond, yearLimit);
            }

            LocalDateTime date = LocalDateTime.of(year, day.getMonthValue(), day.getDayOfMonth(), hour, minute, time.getSecond());
            if (date.getDayOfWeek().getValue() != fields.get(ChronoField.DAY_OF_WEEK)) {
                return null;
            }
            return new HttpDate(date, leapSecond);
        } catch (DateTimeException invalidDate) {
            return null;
        }
    }

    private static int resolveYear(int shortYear, MonthDay day, LocalTime time, boolean leapSecond, LocalDateTime limit) {
        int limitYear = limit.getYear();
        int year = limitYear / 100 * 100 + shortYear;
        if (year > limitYear) {
            return year - 100;
        }
        if (year == limitYear) {
            int comparison = day.compareTo(MonthDay.from(limit));
            if (comparison > 0 || comparison == 0 && (leapSecond || time.isAfter(limit.toLocalTime()))) {
                return year - 100;
            }
        }
        return year;
    }
}
