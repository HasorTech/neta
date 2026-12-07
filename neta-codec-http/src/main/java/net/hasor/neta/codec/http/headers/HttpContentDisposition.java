/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.headers;

/** Parameter syntax shared by HTTP Content-Disposition fields and multipart part headers. */
public final class HttpContentDisposition {
    private HttpContentDisposition() {
    }

    /** Returns the first named parameter, or null for a missing parameter or malformed field. */
    public static String parameter(String header, String param) {
        if (header == null) {
            return null;
        }

        int length = header.length();
        int pos = HttpFieldSyntax.skipOptionalWhitespace(header, 0, length);
        int start = pos;

        while (pos < length && isParameterToken(header.charAt(pos))) {
            pos++;
        }
        if (pos == start) {
            return null;
        }

        String result = null;
        while ((pos = HttpFieldSyntax.skipOptionalWhitespace(header, pos, length)) < length) {
            if (header.charAt(pos++) != ';') {
                return null;
            }

            pos = HttpFieldSyntax.skipOptionalWhitespace(header, pos, length);
            start = pos;
            while (pos < length && isParameterToken(header.charAt(pos))) {
                pos++;
            }
            if (pos == start) {
                return null;
            }

            boolean selected = result == null && pos - start == param.length() && header.regionMatches(true, start, param, 0, param.length());
            pos = HttpFieldSyntax.skipOptionalWhitespace(header, pos, length);
            if (pos == length || header.charAt(pos++) != '=') {
                return null;
            }

            pos = HttpFieldSyntax.skipOptionalWhitespace(header, pos, length);
            if (pos == length) {
                return null;
            }

            if (header.charAt(pos) == '"') {
                pos++;
                StringBuilder decoded = selected ? new StringBuilder() : null;
                boolean closed = false;

                while (pos < length) {
                    char ch = header.charAt(pos++);
                    if (ch == '"') {
                        closed = true;
                        break;
                    }

                    if (ch == '\\') {
                        if (pos == length) {
                            return null;
                        }
                        ch = header.charAt(pos++);
                    }
                    // Headers have already been decoded with the multipart header charset.
                    if (ch != '\t' && (ch < 32 || ch == 127)) {
                        return null;
                    }

                    if (selected) {
                        decoded.append(ch);
                    }
                }
                if (!closed) {
                    return null;
                }

                if (selected) {
                    result = decoded.toString();
                }
            } else {
                start = pos;
                while (pos < length && isParameterToken(header.charAt(pos))) {
                    pos++;
                }
                if (pos == start) {
                    return null;
                }

                if (selected) {
                    result = header.substring(start, pos);
                }
            }
        }

        return result;
    }

    private static boolean isParameterToken(char ch) {
        return ch > 32 && ch < 127 && "()<>@,;:\\\"/[]?=".indexOf(ch) < 0;
    }
}
