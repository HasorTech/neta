/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.headers;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpProtocolStateException;

/** Parses Content-Range fields and checks range syntax for partial and unsatisfied responses. */
public final class HttpContentRange {
    private static final Pattern RANGE_UNIT = Pattern.compile("[!#$%&'*+.^_`|~0-9A-Za-z-]+");
    private static final Pattern BYTE_RANGE = Pattern.compile("([0-9]+)-([0-9]+)/(\\*|[0-9]+)");

    private static final Pattern UNSATISFIED_BYTE_RANGE = Pattern.compile("\\*/[0-9]+");

    private static final long LENGTH_OVERFLOW = -2;

    private final String unit;
    private final String first;
    private final String last;
    private final String complete;
    private final long   length;

    private HttpContentRange(String unit, String first, String last, String complete, long length) {
        this.unit = unit;
        this.first = first;
        this.last = last;
        this.complete = complete;
        this.length = length;
    }

    public String unit() {
        return this.unit;
    }

    public String first() {
        return this.first;
    }

    public String last() {
        return this.last;
    }

    public String complete() {
        return this.complete;
    }

    public long length() {
        return this.length;
    }

    public static HttpContentRange parse(String contentRange) {
        if (contentRange == null) {
            throw new HttpProtocolStateException("206 requires Content-Range for each range");
        }

        String value = StringUtils.trim(contentRange);
        int separator = value.indexOf(' ');
        if (!validUnit(value, separator)) {
            throw new HttpProtocolStateException("invalid range unit in a 206 Content-Range");
        }

        if (!hasRangeValue(value, separator)) {
            throw new HttpProtocolStateException("missing or invalid range in a 206 Content-Range");
        }

        // Extension units define their own offsets (RFC 9110, Section 14.6).
        String unit = value.substring(0, separator);
        if (!StringUtils.equalsIgnoreCase("bytes", unit)) {
            return new HttpContentRange(unit, null, null, null, -1);
        }

        Matcher range = BYTE_RANGE.matcher(value).region(separator + 1, value.length());
        if (!range.matches()) {
            throw new HttpProtocolStateException("invalid byte range in a 206 Content-Range");
        }
        String first = range.group(1);
        String last = range.group(2);
        String complete = range.group(3);
        if (complete.charAt(0) == '*') {
            complete = null;
        }
        if (!consistentByteRange(first, last, complete)) {
            throw new HttpProtocolStateException("inconsistent byte range in a 206 Content-Range");
        }
        return new HttpContentRange(unit, first, last, complete, rangeLength(first, last));
    }

    /**
     * Validates an optional Content-Range field supplied on a 416 response.
     * Byte units can indicate the complete length with a wildcard or carry a valid byte range.
     */
    public static void validateForUnsatisfiedResponse(String contentRange) {
        String value = StringUtils.strip(contentRange, " \t");
        if (value == null) {
            return;
        }

        int separator = value.indexOf(' ');
        if (!validUnit(value, separator) || !hasRangeValue(value, separator)) {
            throw new HttpProtocolStateException("Invalid Content-Range in a 416 response");
        }
        // Application-defined units can use their own offset syntax.
        if (!StringUtils.equalsIgnoreCase("bytes", value.substring(0, separator))) {
            return;
        }

        int rangeStart = separator + 1;
        if (value.charAt(rangeStart) == '*' && UNSATISFIED_BYTE_RANGE.matcher(value).region(rangeStart, value.length()).matches()) {
            return;
        }
        Matcher range = BYTE_RANGE.matcher(value).region(rangeStart, value.length());
        if (!range.matches()) {
            throw new HttpProtocolStateException("Invalid byte Content-Range in a 416 response");
        }
        if (!consistentByteRange(range.group(1), range.group(2), range.group(3))) {
            throw new HttpProtocolStateException("Inconsistent byte Content-Range in a 416 response");
        }
    }

    private static boolean validUnit(String value, int separator) {
        return separator >= 1 && RANGE_UNIT.matcher(value).region(0, separator).matches();
    }

    private static boolean hasRangeValue(String value, int separator) {
        int start = separator + 1;
        return start < value.length() && value.charAt(start) != ' ' && value.charAt(start) != '\t';
    }

    private static boolean consistentByteRange(String first, String last, String complete) {
        boolean unknownLength = complete == null || complete.charAt(0) == '*';
        return compareOffsets(first, last) <= 0 && (unknownLength || compareOffsets(last, complete) < 0);
    }

    public static boolean matchesLength(long length, long bytes, boolean end) {
        if (length == -1 || (length == LENGTH_OVERFLOW && !end)) {
            return true;
        }
        return end ? length == bytes : bytes <= length;
    }

    // Subtract decimal offsets without limiting their size. Only the resulting length must fit the byte counter.
    private static long rangeLength(String first, String last) {
        long length = 1;
        long place = 1;
        int borrow = 0;
        for (int lo = first.length() - 1, hi = last.length() - 1; lo >= 0 || hi >= 0; lo--, hi--) {
            int lowDigit = lo >= 0 ? first.charAt(lo) - '0' : 0;
            int highDigit = hi >= 0 ? last.charAt(hi) - '0' : 0;
            int digit = highDigit - lowDigit - borrow;
            borrow = digit < 0 ? 1 : 0;
            if (borrow != 0) {
                digit += 10;
            }
            if (digit != 0) {
                if (place == 0 || digit > (Long.MAX_VALUE - length) / place) {
                    return LENGTH_OVERFLOW;
                }
                length += digit * place;
            }
            place = place > Long.MAX_VALUE / 10 ? 0 : place * 10;
        }
        return length;
    }

    // The wire grammar does not impose a maximum number of decimal digits.
    public static int compareOffsets(String left, String right) {
        int leftStart = firstSignificantDigit(left);
        int rightStart = firstSignificantDigit(right);
        int leftLength = left.length() - leftStart;
        int rightLength = right.length() - rightStart;
        if (leftLength != rightLength) {
            return Integer.compare(leftLength, rightLength);
        }
        return left.substring(leftStart).compareTo(right.substring(rightStart));
    }

    private static int firstSignificantDigit(String value) {
        int start = 0;
        while (start < value.length() - 1 && value.charAt(start) == '0') {
            start++;
        }
        return start;
    }
}
