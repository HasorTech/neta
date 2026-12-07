/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.internal;
import net.hasor.neta.codec.http.HttpBadRequestException;

/** Parameter scanning for the server's multipart metadata and text conversion. */
final class MultipartHeaderParameters {
    private MultipartHeaderParameters() {
    }

    static String charset(String contentType) {
        return parameter(contentType, "charset");
    }

    static boolean isPlainText(String contentType) {
        if (contentType == null) {
            return true;
        }

        int start = skipSpace(contentType, 0);
        int end = tokenEnd(contentType, start);
        boolean text = end - start == 4 && contentType.regionMatches(true, start, "text", 0, 4);

        int pos = skipSpace(contentType, end);
        if (pos == contentType.length() || contentType.charAt(pos++) != '/') {
            throw malformed();
        }

        start = skipSpace(contentType, pos);
        end = tokenEnd(contentType, start);
        return text && end - start == 5 && contentType.regionMatches(true, start, "plain", 0, 5);
    }

    private static String parameter(String header, String param) {
        if (header == null) {
            return null;
        }

        int length = header.length();
        int pos = tokenEnd(header, skipSpace(header, 0));
        int start;
        pos = skipSpace(header, pos);
        if (pos == length || header.charAt(pos++) != '/') {
            throw malformed();
        }
        pos = tokenEnd(header, skipSpace(header, pos));

        String result = null;
        while ((pos = skipSpace(header, pos)) < length) {
            if (header.charAt(pos++) != ';') {
                throw malformed();
            }

            pos = skipSpace(header, pos);
            start = pos;
            while (pos < length && isToken(header.charAt(pos)))
                pos++;
            if (pos == start) {
                throw malformed();
            }

            boolean matches = pos - start == param.length() && header.regionMatches(true, start, param, 0, param.length());
            if (matches && result != null) {
                throw new HttpBadRequestException("Ambiguous multipart charset");
            }

            boolean selected = matches && result == null;
            pos = skipSpace(header, pos);
            if (pos == length || header.charAt(pos++) != '=') {
                throw malformed();
            }

            pos = skipSpace(header, pos);
            if (pos == length) {
                throw malformed();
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
                            throw malformed();
                        }
                        ch = header.charAt(pos++);
                    }
                    // Multipart names were already decoded with the header charset.
                    if (ch != '\t' && (ch < 32 || ch == 127)) {
                        throw malformed();
                    }

                    if (selected) {
                        decoded.append(ch);
                    }
                }
                if (!closed) {
                    throw malformed();
                }

                if (selected) {
                    result = decoded.toString();
                }
            } else {
                start = pos;
                while (pos < length && isToken(header.charAt(pos)))
                    pos++;
                if (pos == start) {
                    throw malformed();
                }

                if (selected) {
                    result = header.substring(start, pos);
                }
            }
        }

        return result;
    }

    private static boolean isToken(char ch) {
        return ch > 32 && ch < 127 && "()<>@,;:\\\"/[]?=".indexOf(ch) < 0;
    }

    private static int skipOws(String value, int pos) {
        while (pos < value.length() && (value.charAt(pos) == ' ' || value.charAt(pos) == '\t'))
            pos++;
        return pos;
    }

    private static int tokenEnd(String value, int start) {
        int pos = start;
        while (pos < value.length() && isToken(value.charAt(pos)))
            pos++;
        if (pos == start) {
            throw malformed();
        }

        return pos;
    }

    private static int skipSpace(String value, int pos) {
        while (true) {
            pos = skipOws(value, pos);
            if (pos == value.length() || value.charAt(pos) != '(') {
                return pos;
            }

            // MIME comments can nest; scan iteratively without joining adjacent tokens.
            int depth = 1;
            pos++;
            while (pos < value.length() && depth > 0) {
                char ch = value.charAt(pos++);
                if (ch == '\\') {
                    if (pos == value.length()) {
                        throw malformed();
                    }
                    ch = value.charAt(pos++);
                } else if (ch == '(') {
                    depth++;
                } else if (ch == ')') {
                    depth--;
                }
                if (ch != '\t' && (ch < 32 || ch == 127)) {
                    throw malformed();
                }
            }
            if (depth != 0) {
                throw malformed();
            }
        }
    }

    private static HttpBadRequestException malformed() {
        return new HttpBadRequestException("Malformed multipart header parameters");
    }
}
