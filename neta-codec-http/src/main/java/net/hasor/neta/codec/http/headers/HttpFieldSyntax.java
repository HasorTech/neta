/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.headers;
import net.hasor.cobble.CharUtils;

/** Lexical rules shared by HTTP header value parsers. */
public final class HttpFieldSyntax {
    private HttpFieldSyntax() {
    }

    /** Advances past SP and HTAB within the supplied field bounds. */
    public static int skipOptionalWhitespace(String value, int pos, int end) {
        while (pos < end) {
            char ch = value.charAt(pos);
            if (ch != ' ' && ch != '\t') {
                break;
            }
            pos++;
        }
        return pos;
    }

    /** Checks whether a byte or character may appear in an HTTP token. */
    public static boolean isTokenCharacter(int value) {
        return (value >= 0 && value <= 127 && CharUtils.isAsciiAlphanumeric((char) value)) || "!#$%&'*+-.^_`|~".indexOf(value) >= 0;
    }
}
