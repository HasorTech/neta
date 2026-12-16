/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteSet;

/** Shared URI grammar used by HTTP request targets and header fields. */
public final class HttpUriUtils {
    private HttpUriUtils() {
    }

    /** Validates a textual request target using HTTP/1 request-line rules. */
    public static void validateHttp1RequestTarget(String target, HttpMethod method) {
        if (target == null) {
            throw new HttpBadRequestException("missing request target");
        }

        for (int i = 0; i < target.length(); i++) {
            if (target.charAt(i) > 127) {
                throw new HttpBadRequestException("non-ASCII request target");
            }
        }
        ByteBuf buffer = ByteBuf.wrap(target.getBytes(StandardCharsets.US_ASCII));
        try {
            validateHttp1RequestTarget(buffer, 0, buffer.readableBytes(), method);
        } finally {
            buffer.release();
        }
    }

    static void validateHttp1RequestTarget(ByteBuf line, int start, int length, HttpMethod method) {
        if (length == 0) {
            throw new HttpBadRequestException("empty request target");
        }

        int end = start + length;
        if (HttpMethod.CONNECT.equals(method)) {
            int hostEnd = validateHost(line, start, length);
            validateConnectPort(line, null, start, hostEnd, end);
            return;
        }
        if (length == 1 && line.getByte(start) == '*') {
            if (!HttpMethod.OPTIONS.equals(method)) {
                throw new HttpBadRequestException("asterisk target requires OPTIONS");
            }
            return;
        }

        int pathStart = start;
        if (line.getByte(start) != '/') {
            int schemeEnd = start;
            while (schemeEnd < end && line.getByte(schemeEnd) != ':') {
                int value = line.getByte(schemeEnd);
                if (!isUriSchemeCharacter(value, schemeEnd == start)) {
                    throw new HttpBadRequestException("invalid request-target scheme");
                }

                schemeEnd++;
            }
            if (schemeEnd == start || schemeEnd == end) {
                throw new HttpBadRequestException("request target must be an absolute path or URI");
            }

            int schemeLength = schemeEnd - start;
            // Allow four characters or five when the last one is s.
            boolean http = (schemeLength == 4 || schemeLength == 5 && (line.getByte(start + 4) | 32) == 's') &&
                    // Match the common http prefix.
                    (line.getByte(start) | 32) == 'h' && (line.getByte(start + 1) | 32) == 't' && (line.getByte(start + 2) | 32) == 't' && (line.getByte(start + 3) | 32) == 'p';
            pathStart = schemeEnd + 1;
            if (pathStart + 1 < end && line.getByte(pathStart) == '/' && line.getByte(pathStart + 1) == '/') {
                int authorityStart = pathStart + 2;
                int authorityEnd = authorityStart;
                int userEnd = -1;

                while (authorityEnd < end && line.getByte(authorityEnd) != '/' && line.getByte(authorityEnd) != '?') {
                    if (line.getByte(authorityEnd) == '@') {
                        userEnd = authorityEnd;
                    }
                    authorityEnd++;
                }
                if (userEnd >= 0) {
                    if (http) {
                        throw new HttpBadRequestException("userinfo in HTTP request target");
                    }

                    validateUriComponent(line, null, authorityStart, userEnd, false);
                    authorityStart = userEnd + 1;
                }
                int hostEnd = validateHost(line, authorityStart, authorityEnd - authorityStart);
                if (http && hostEnd == authorityStart) {
                    throw new HttpBadRequestException("empty HTTP request-target host");
                }

                pathStart = authorityEnd;
            } else if (http) {
                throw new HttpBadRequestException("HTTP request target requires an authority");
            }
        }
        validateUriComponent(line, null, pathStart, end, true);
    }

    public static void validateAuthority(String authority, boolean httpScheme, boolean classicConnect) {
        int start = 0;
        int end = authority.length();
        int userEnd = authority.indexOf('@');
        if (userEnd >= 0) {
            if (httpScheme || classicConnect) {
                throw new HttpBadRequestException("userinfo in HTTP authority");
            }

            validateUriComponent(null, authority, 0, userEnd, false);
            start = userEnd + 1;
        }
        int hostEnd = validateHost(null, authority, start, end - start);
        if (httpScheme && hostEnd == start) {
            throw new HttpBadRequestException("empty HTTP authority host");
        }

        if (classicConnect) {
            validateConnectPort(null, authority, start, hostEnd, end);
        }
    }

    private static void validateConnectPort(ByteBuf line, String text, int start, int hostEnd, int end) {
        if (hostEnd == start || hostEnd >= end - 1) {
            throw new HttpBadRequestException("CONNECT requires a host and port");
        }

        int port = 0;
        for (int i = hostEnd + 1; i < end; i++) {
            port = port * 10 + characterAt(line, text, i) - '0';
            if (port > 65535) {
                throw new HttpBadRequestException("invalid CONNECT port");
            }
        }
        if (port == 0) {
            throw new HttpBadRequestException("invalid CONNECT port");
        }
    }

    public static void validatePathAndQuery(String path) {
        validateUriComponent(null, path, 0, path.length(), true);
    }

    private static void validateUriComponent(ByteBuf line, String text, int start, int end, boolean pathAndQuery) {
        ByteSet characters = pathAndQuery ? PATH_AND_QUERY_CHARACTERS : USER_INFO_CHARACTERS;
        if (componentEnd(line, text, start, end, characters) != end) {
            throw new HttpBadRequestException("invalid request-target octet");
        }
    }

    /** Returns the first byte outside the path and query grammar, including the request-line separator. */
    static int pathAndQueryEnd(ByteBuf line, int start, int end) {
        return componentEnd(line, null, start, end, PATH_AND_QUERY_CHARACTERS);
    }

    private static int componentEnd(ByteBuf line, String text, int start, int end, ByteSet characters) {
        int index = start;
        while (index < end) {
            if (line != null) {
                index += characters.matchingPrefix(line, index, end - index);
            } else {
                while (index < end && characters.contains(text.charAt(index))) {
                    index++;
                }
            }

            // A percent escape separates runs of ordinary URI characters.
            if (end - index < 3 || characterAt(line, text, index) != '%' || !isHex(characterAt(line, text, index + 1)) || !isHex(characterAt(line, text, index + 2))) {
                break;
            }

            index += 3;
        }

        return index;
    }

    private static boolean isAlpha(int value) {
        return value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z';
    }

    public static boolean isUriScheme(String scheme) {
        if (StringUtils.isEmpty(scheme)) {
            return false;
        }
        for (int i = 0; i < scheme.length(); i++) {
            if (!isUriSchemeCharacter(scheme.charAt(i), i == 0)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isUriSchemeCharacter(int value, boolean first) {
        // A scheme starts with a letter.
        return isAlpha(value) ||
                // Subsequent characters can also be digits or punctuation.
                !first && (value >= '0' && value <= '9' || value == '+' || value == '-' || value == '.');
    }

    static int validateHost(ByteBuf line, int start, int length) {
        return validateHost(line, null, start, length);
    }

    public static int validateHost(String host) {
        return validateHost(null, host, 0, host.length());
    }

    private static int validateHost(ByteBuf line, String text, int start, int length) {
        int end = start + length;
        int index = start;
        if (index < end && characterAt(line, text, index) == '[') {
            int closing = ++index;
            while (closing < end && characterAt(line, text, closing) != ']') {
                closing++;
            }
            if (closing == end || closing == index) {
                throw new HttpBadRequestException("invalid Host IP literal");
            }

            validateHostLiteral(line, text, index, closing);
            index = closing + 1;
        } else {
            index = componentEnd(line, text, index, end, HOST_CHARACTERS);
            if (index < end && characterAt(line, text, index) != ':') {
                throw new HttpBadRequestException("invalid Host name");
            }
        }

        int hostEnd = index;
        if (index < end) {
            if (characterAt(line, text, index++) != ':') {
                throw new HttpBadRequestException("invalid Host suffix");
            }
            // The field grammar is *DIGIT; connecting to a transport port is a separate operation.
            while (index < end) {
                int value = characterAt(line, text, index++);
                if (value < '0' || value > '9') {
                    throw new HttpBadRequestException("invalid Host port");
                }
            }
        }
        return hostEnd;
    }

    private static void validateHostLiteral(ByteBuf line, String text, int start, int end) {
        if (characterAt(line, text, start) == 'v' || characterAt(line, text, start) == 'V') {
            int index = start + 1;
            while (index < end && isHex(characterAt(line, text, index))) {
                index++;
            }
            if (index == start + 1 || index >= end - 1 || characterAt(line, text, index++) != '.') {
                throw new HttpBadRequestException("invalid Host IPvFuture version");
            }

            while (index < end) {
                int value = characterAt(line, text, index++);
                if (value != ':' && !isHostNameCharacter(value)) {
                    throw new HttpBadRequestException("invalid Host IPvFuture address");
                }
            }

            return;
        }

        boolean dotted = false;
        int component = start;

        for (int i = start; i < end; i++) {
            int value = characterAt(line, text, i);
            if (value == ':') {
                component = i + 1;
            } else if (value == '.') {
                // URI accepts leading zeroes in embedded IPv4; RFC 3986 dec-octet does not.
                if (i - component > 1 && characterAt(line, text, component) == '0') {
                    throw new HttpBadRequestException("invalid Host embedded IPv4 octet");
                }

                component = i + 1;
                dotted = true;
            } else if (!isHex(value)) {
                throw new HttpBadRequestException("invalid Host IPv6 address");
            }
        }
        if (dotted && end - component > 1 && characterAt(line, text, component) == '0') {
            throw new HttpBadRequestException("invalid Host embedded IPv4 octet");
        }

        try {
            // The JDK parser validates IPv6 without resolving it or consulting network interfaces.
            String literal = line != null ? line.getString(start, end - start, StandardCharsets.ISO_8859_1) : text.substring(start, end);
            new URI("http://[" + literal + "]/").parseServerAuthority();
        } catch (URISyntaxException e) {
            throw new HttpBadRequestException("invalid Host IPv6 address", e);
        }
    }

    private static int characterAt(ByteBuf line, String text, int index) {
        return line != null ? line.getByte(index) : text.charAt(index);
    }

    // RFC 3986 uses the same unreserved and sub-delimiter bytes in reg-name, userinfo, path and query.
    private static final String  REG_NAME                  = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-._~!$&'()*+,;=";
    private static final ByteSet HOST_CHARACTERS           = new ByteSet(ch -> REG_NAME.indexOf(ch) >= 0);
    private static final ByteSet USER_INFO_CHARACTERS      = new ByteSet(ch -> HOST_CHARACTERS.contains(ch) || ch == ':');
    private static final ByteSet PATH_AND_QUERY_CHARACTERS = new ByteSet(ch -> USER_INFO_CHARACTERS.contains(ch) || ch == '/' || ch == '@' || ch == '?');

    private static boolean isHostNameCharacter(int value) {
        return HOST_CHARACTERS.contains(value);
    }

    private static boolean isHex(int value) {
        return value >= '0' && value <= '9' || value >= 'a' && value <= 'f' || value >= 'A' && value <= 'F';
    }

}
