/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.headers;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import net.hasor.cobble.StringUtils;

/** The unit and range count reported by the Range request field. */
public final class HttpRange {
    private static final Pattern RANGE_UNIT              = Pattern.compile("[!#$%&'*+.^_`|~0-9A-Za-z-]+");
    private static final Pattern BYTE_RANGE              = Pattern.compile("([0-9]*)-([0-9]*)");
    private static final Pattern OTHER_RANGE             = Pattern.compile("[\\x21-\\x2B\\x2D-\\x7E]+");
    private static final int     MAX_EMPTY_RANGE_MEMBERS = 16;

    private final String  unit;
    private final int     count;
    private final boolean potentiallySatisfiable;

    private HttpRange(String unit, int count, boolean potentiallySatisfiable) {
        this.unit = unit;
        this.count = count;
        this.potentiallySatisfiable = potentiallySatisfiable;
    }

    public String unit() {
        return this.unit;
    }

    public int count() {
        return this.count;
    }

    /** Whether at least one member could select bytes before the representation length is known. */
    public boolean potentiallySatisfiable() {
        return this.potentiallySatisfiable;
    }

    /** Parses the Range field syntax, returning null for a missing or malformed field. */
    public static HttpRange parse(String value) {
        String range = StringUtils.strip(value, " \t");
        if (StringUtils.isEmpty(range)) {
            return null;
        }
        int separator = range.indexOf('=');
        if (separator < 1 || !RANGE_UNIT.matcher(range).region(0, separator).matches()) {
            return null;
        }

        String unit = range.substring(0, separator);
        boolean bytes = StringUtils.equalsIgnoreCase("bytes", unit);
        boolean potentiallySatisfiable = false;
        int count = 0;
        int empty = 0;
        int start = separator + 1;
        while (start <= range.length()) {
            int comma = range.indexOf(',', start);
            int end = comma < 0 ? range.length() : comma;
            String member = StringUtils.strip(range.substring(start, end), " \t");
            if (StringUtils.isEmpty(member)) {
                // RFC 9110 §5.6.1.2 permits bounding ignored empty list members.
                if (++empty > MAX_EMPTY_RANGE_MEMBERS) {
                    return null;
                }
            } else {
                if (!validMember(member, bytes)) {
                    return null;
                }
                // A zero byte suffix is valid grammar but cannot select any bytes (RFC 9110 §14.1.2).
                potentiallySatisfiable = potentiallySatisfiable || !bytes || member.charAt(0) != '-' || !StringUtils.containsOnly(member, "-0");
                count++;
            }
            start = end + 1;
        }
        return count == 0 ? null : new HttpRange(unit, count, potentiallySatisfiable);
    }

    private static boolean validMember(String member, boolean bytes) {
        // Extension units define their own range syntax within the generic VCHAR grammar.
        if (!bytes) {
            return OTHER_RANGE.matcher(member).matches();
        }
        Matcher match = BYTE_RANGE.matcher(member);
        if (!match.matches()) {
            return false;
        }
        String first = match.group(1);
        String last = match.group(2);
        if (StringUtils.isEmpty(first) || StringUtils.isEmpty(last)) {
            return StringUtils.isNotEmpty(first) || StringUtils.isNotEmpty(last);
        }

        // Offsets are unbounded decimal numbers. Ignore leading zeroes before comparing length and digits.
        return HttpContentRange.compareOffsets(first, last) <= 0;
    }
}
