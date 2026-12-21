/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.headers;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpBodyCoding;
import net.hasor.neta.codec.http.HttpHeaderValues;

/**
 * Weighted HTTP preferences (RFC 9110 section 12). Quality is expressed in thousandths.
 * Matches tokens or base media types. Parameters other than q do not distinguish variants.
 * Callers decide how to handle absent fields and offers with no acceptable match.
 */
public final class HttpNegotiation {
    private final Map<String, Integer> weights = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);

    private HttpNegotiation() {
    }

    /** Parse one field line. Invalid weights exclude the affected member. */
    public static HttpNegotiation parse(String value) {
        var result = new HttpNegotiation();
        scan(value, result.weights);
        return result;
    }

    /** Combine all field lines. Repeated names retain the highest weight. */
    public static HttpNegotiation parse(Iterable<String> values) {
        var result = new HttpNegotiation();
        for (String value : values) {
            scan(value, result.weights);
        }
        return result;
    }

    /** Select an enabled response coding, or null to keep the body uncompressed. */
    public static HttpBodyCoding selectEncoding(Iterable<String> values, Set<HttpBodyCoding> enabled) {
        if (enabled.isEmpty()) {
            return null;
        }
        var preferences = parse(values);
        Integer alias = preferences.weights.remove(HttpHeaderValues.X_GZIP);
        if (alias != null) {
            preferences.weights.merge(HttpHeaderValues.GZIP, alias, Math::max);
        }

        // Offer enabled codings in server preference order. Only an explicit identity can outrank them.
        String selected;
        if (enabled.size() == 1) {
            selected = preferences.select(enabled.iterator().next().token());
        } else {
            selected = preferences.select(HttpHeaderValues.GZIP, HttpHeaderValues.DEFLATE);
        }
        if (selected == null || preferences.explicitQuality(HttpHeaderValues.IDENTITY) > preferences.quality(selected)) {
            return null;
        }
        return HttpBodyCoding.fromToken(selected);
    }

    /** Weight of a literal entry, or -1 if it was not listed. */
    public int explicitQuality(String name) {
        return this.weights.getOrDefault(name, -1);
    }

    /** Prefer exact matches, then media ranges, then the global wildcard. Unmatched offers score zero. */
    public int quality(String name) {
        int weight = this.explicitQuality(name);
        if (weight >= 0) {
            return weight;
        }

        int slash = name.indexOf('/');
        if (slash < 0) {
            return this.weights.getOrDefault("*", 0);
        }
        String range = name.substring(0, slash + 1) + "*";
        return this.weights.getOrDefault(range, this.weights.getOrDefault("*/*", 0));
    }

    /** Highest positive weight among the available offers. Argument order breaks ties. */
    public String select(String... offers) {
        int best = 0;
        String selected = null;
        for (String offer : offers) {
            int weight = this.quality(offer);
            if (weight > best) {
                best = weight;
                selected = offer;
            }
        }
        return selected;
    }

    /** Whether a named entry is explicitly accepted and no other member has higher weight. */
    public boolean prefersExplicit(String name) {
        int weight = this.explicitQuality(name);
        if (weight <= 0) {
            return false;
        }
        for (int other : this.weights.values()) {
            if (other > weight) {
                return false;
            }
        }
        return true;
    }

    /** Parse a qvalue such as 0.125, returning 125, or -1 for invalid syntax. */
    public static int parseQuality(String value) {
        return StringUtils.isEmpty(value) ? -1 : parseQuality(value, 0, value.length());
    }

    private static int parseQuality(String value, int start, int end) {
        int length = end - start;
        if (length < 1 || length > 5) {
            return -1;
        }
        char whole = value.charAt(start);
        if ((whole != '0' && whole != '1') || (length > 1 && value.charAt(start + 1) != '.')) {
            return -1;
        }

        int weight = (whole - '0') * 1000;
        for (int i = start + 2, place = 100; i < end; i++, place /= 10) {
            int digit = value.charAt(i) - '0';
            if (digit < 0 || digit > 9 || (whole == '1' && digit != 0)) {
                return -1;
            }
            weight += digit * place;
        }
        return weight;
    }

    /** Check q syntax without allocating a preference map on the HTTP codec path. */
    public static boolean hasValidWeights(String value) {
        return scan(value, null);
    }

    private static boolean scan(String value, Map<String, Integer> target) {
        int start = 0;
        int nameStart = 0;
        int nameEnd = -1;
        int weight = -1;
        for (int i = 0; i <= value.length(); i++) {
            char ch = i == value.length() ? ',' : value.charAt(i);
            if (ch == '"') {
                // Commas, semicolons and escaped quotes belong to this parameter.
                while (++i < value.length() && value.charAt(i) != '"') {
                    if (value.charAt(i) == '\\') {
                        i++;
                    }
                }
                if (i >= value.length()) {
                    return false;
                }
                continue;
            }
            if (ch != ';' && ch != ',') {
                continue;
            }

            int end = i;
            start = HttpFieldSyntax.skipOptionalWhitespace(value, start, end);
            while (end > start && (value.charAt(end - 1) == ' ' || value.charAt(end - 1) == '\t')) {
                end--;
            }
            if (nameEnd < 0) {
                nameStart = start;
                nameEnd = end;
            } else if (isWeight(value, start, end)) {
                boolean hasEquals = start + 1 < end && value.charAt(start + 1) == '=';
                int parsed = hasEquals ? parseQuality(value, start + 2, end) : -1;
                if (weight >= 0 || parsed < 0) {
                    if (target == null) {
                        return false;
                    }
                    parsed = 0;
                }
                weight = parsed;
            }

            if (ch == ',') {
                if (target != null && nameEnd > nameStart) {
                    target.merge(value.substring(nameStart, nameEnd), weight < 0 ? 1000 : weight, Math::max);
                }
                nameEnd = -1;
                weight = -1;
            }
            start = i + 1;
        }
        return true;
    }

    private static boolean isWeight(String value, int start, int end) {
        if (start == end || (value.charAt(start) != 'q' && value.charAt(start) != 'Q')) {
            return false;
        }
        if (start + 1 == end) {
            return true;
        }
        char next = value.charAt(start + 1);
        return next == '=' || next == ' ' || next == '\t';
    }
}
