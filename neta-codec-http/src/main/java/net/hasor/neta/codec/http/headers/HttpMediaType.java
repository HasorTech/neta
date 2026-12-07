/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.headers;
import net.hasor.cobble.CharUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpHeaderValues;

/** Syntax and parameters of HTTP media type fields. */
public final class HttpMediaType {
    private HttpMediaType() {
    }

    /** Reads the type and subtype before any parameters, without validating the field. */
    public static String baseType(String value) {
        return StringUtils.strip(StringUtils.substringBefore(value, ";"), " \t");
    }

    /** Checks the syntax of a single HTTP media type and its parameters. */
    public static boolean isValid(String value) {
        return scanMediaType(value, false) != null;
    }

    /** Returns a valid boundary, or null if the media type or boundary cannot be used. */
    public static String multipartBoundary(String value) {
        return scanMediaType(value, true);
    }

    /** Checks a decoded multipart boundary value against the MIME length and character rules. */
    public static boolean isValidMultipartBoundary(String boundary) {
        if (StringUtils.isEmpty(boundary) || boundary.length() > 70 || boundary.charAt(boundary.length() - 1) == ' ') {
            return false;
        }

        for (int i = 0; i < boundary.length(); i++) {
            char ch = boundary.charAt(i);
            if (!CharUtils.isAsciiAlphanumeric(ch) && "'()+_,-./:=? ".indexOf(ch) < 0) {
                return false;
            }
        }
        return true;
    }

    // Validation returns an empty marker for a valid field. Extraction requires a boundary.
    private static String scanMediaType(String value, boolean extractBoundary) {
        if (value == null) {
            return null;
        }

        int end = value.length();
        int start = HttpFieldSyntax.skipOptionalWhitespace(value, 0, end);
        int pos = mediaTokenEnd(value, start, end);
        if (pos == start || pos == end || value.charAt(pos++) != '/') {
            return null;
        }

        start = pos;
        pos = mediaTokenEnd(value, start, end);
        if (pos == start) {
            return null;
        }

        String boundary = null;
        while (pos < end) {
            pos = HttpFieldSyntax.skipOptionalWhitespace(value, pos, end);
            if (pos == end) {
                break;
            }
            if (value.charAt(pos++) != ';') {
                return null;
            }

            // Empty semicolon-delimited parameters are valid.
            start = HttpFieldSyntax.skipOptionalWhitespace(value, pos, end);
            pos = start;
            if (pos == end || value.charAt(pos) == ';') {
                continue;
            }

            pos = mediaTokenEnd(value, start, end);
            boolean boundaryParameter = extractBoundary && pos - start == HttpHeaderValues.BOUNDARY.length() && value.regionMatches(true, start, HttpHeaderValues.BOUNDARY, 0, HttpHeaderValues.BOUNDARY.length());
            if (pos == start || pos == end || value.charAt(pos++) != '=' || pos == end) {
                return null;
            }

            String parameter = null;
            if (value.charAt(pos) == '"') {
                pos++;
                StringBuilder decoded = boundaryParameter ? new StringBuilder() : null;
                boolean closed = false;
                while (pos < end) {
                    char ch = value.charAt(pos++);
                    if (ch == '"') {
                        closed = true;
                        break;
                    }
                    if (ch == '\\') {
                        if (pos == end) {
                            return null;
                        }
                        ch = value.charAt(pos++);
                    }
                    if (ch != '\t' && (ch < 0x20 || ch == 0x7f || ch > 0xff)) {
                        return null;
                    }
                    if (decoded != null) {
                        if (decoded.length() == 70) {
                            return null;
                        }
                        decoded.append(ch);
                    }
                }
                if (!closed) {
                    return null;
                }
                if (decoded != null) {
                    parameter = decoded.toString();
                }
            } else {
                start = pos;
                pos = mediaTokenEnd(value, start, end);
                if (pos == start) {
                    return null;
                }
                if (boundaryParameter) {
                    if (pos - start > 70) {
                        return null;
                    }
                    parameter = value.substring(start, pos);
                }
            }

            if (boundaryParameter) {
                if (boundary != null || !isValidMultipartBoundary(parameter)) {
                    return null;
                }
                boundary = parameter;
            }
        }

        return extractBoundary ? boundary : "";
    }

    private static int mediaTokenEnd(String value, int pos, int end) {
        while (pos < end && HttpFieldSyntax.isTokenCharacter(value.charAt(pos))) {
            pos++;
        }
        return pos;
    }
}
