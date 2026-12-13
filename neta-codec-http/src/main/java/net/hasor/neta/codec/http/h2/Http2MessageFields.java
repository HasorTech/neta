/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.net.InetAddress;
import java.net.UnknownHostException;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.ref.RecycleObjectPool;
import net.hasor.neta.codec.http.*;

/** Validates the ordered field section without interrupting the connection's HPACK state. */
final class Http2MessageFields {
    private static final RecycleObjectPool<Http2MessageFields> INBOUND_FIELDS = new RecycleObjectPool<>(Http2MessageFields::new, fields -> {
    }, Http2MessageFields::clear);

    private long    streamId;
    private boolean request;
    private boolean trailers;
    private boolean extendedConnect;
    private boolean connectResponse;
    private boolean regularSeen;
    private int     pseudoFields;
    private String  error;
    private boolean invalidFieldSyntax;
    private String  host;
    private boolean cookieSeen;
    private boolean applicationHeaders;
    String  method;
    String  scheme;
    String  authority;
    String  path;
    String  protocol;
    int     status;
    long    contentLength = -1;
    boolean expectContinue;
    boolean methodSensitive;
    boolean schemeSensitive;
    boolean pathSensitive;
    boolean authoritySensitive;
    boolean protocolSensitive;
    boolean statusSensitive;
    boolean ignoreResponseTe;
    boolean normalizeContentLength;
    boolean mergeCookies;

    Http2MessageFields(long streamId, boolean request, boolean trailers, boolean extendedConnect) {
        this(streamId, request, trailers, extendedConnect, false);
    }

    private Http2MessageFields() {
    }

    private Http2MessageFields(long streamId, boolean request, boolean trailers, boolean extendedConnect, boolean connectResponse) {
        this.streamId = streamId;
        this.request = request;
        this.trailers = trailers;
        this.extendedConnect = extendedConnect;
        this.connectResponse = connectResponse;
    }

    static Http2MessageFields acquireInbound(Http2Stream stream, boolean request, boolean extendedConnect) {
        Http2MessageFields fields = INBOUND_FIELDS.get();
        fields.streamId = stream.streamId();
        fields.request = request;
        fields.trailers = stream.isInitialHeadersEmitted();
        fields.extendedConnect = extendedConnect;
        fields.connectResponse = !request && stream.isRequestMethod(HttpMethod.CONNECT);
        fields.applicationHeaders = true;
        return fields;
    }

    void recycleInbound() {
        INBOUND_FIELDS.recycle(this);
    }

    private void clear() {
        this.regularSeen = false;
        this.pseudoFields = 0;
        this.error = null;
        this.invalidFieldSyntax = false;
        this.host = null;
        this.cookieSeen = false;
        this.method = null;
        this.scheme = null;
        this.authority = null;
        this.path = null;
        this.protocol = null;
        this.status = 0;
        this.contentLength = -1;
        this.expectContinue = false;
        this.methodSensitive = false;
        this.schemeSensitive = false;
        this.pathSensitive = false;
        this.authoritySensitive = false;
        this.protocolSensitive = false;
        this.statusSensitive = false;
        this.ignoreResponseTe = false;
        this.normalizeContentLength = false;
        this.mergeCookies = false;
    }

    DefaultHttpHeaders newHeaderBlock() {
        if (!this.applicationHeaders) {
            return HttpObjectUtils.newHeaders();
        }
        return this.trailers ? HttpObjectUtils.newTrailers() : HttpObjectUtils.newLastHeaders();
    }

    boolean field(String name, String value) {
        return this.field(name, value, false);
    }

    boolean field(String name, String value, boolean sensitive) {
        return this.field(name, value, sensitive, false);
    }

    boolean field(String name, String value, boolean sensitive, boolean staticName) {
        if (this.error != null) {
            return false;
        }

        boolean pseudo = name.startsWith(":");
        // Only names resolved from HPACK's fixed dictionary have known-valid syntax.
        if (!staticName) {
            if (name.length() == (pseudo ? 1 : 0)) {
                return invalidFieldSyntax("empty field name");
            }

            for (int i = pseudo ? 1 : 0; i < name.length(); i++) {
                char c = name.charAt(i);
                if (!token(c) || (c >= 'A' && c <= 'Z')) {
                    return invalidFieldSyntax("invalid or uppercase field name");
                }
            }
        }

        int length = value.length();
        if (length > 0 && (whitespace(value.charAt(0)) || whitespace(value.charAt(length - 1)))) {
            return invalidFieldSyntax("invalid field value");
        }
        for (int i = 0; i < length; i++) {
            char c = value.charAt(i);
            if ((c < 32 && c != '\t') || c == 127 || c > 255) {
                return invalidFieldSyntax("invalid field value");
            }
        }

        if (pseudo) {
            if (this.trailers || this.regularSeen) {
                return invalid("pseudo-header after a regular field or in trailers");
            }

            int bit;
            switch (name) {
                case ":method":
                    bit = 1;
                    this.method = value;
                    this.methodSensitive = sensitive;
                    break;
                case ":scheme":
                    bit = 2;
                    this.scheme = value;
                    this.schemeSensitive = sensitive;
                    break;
                case ":authority":
                    bit = 4;
                    this.authority = value;
                    this.authoritySensitive = sensitive;
                    break;
                case ":path":
                    bit = 8;
                    this.path = value;
                    this.pathSensitive = sensitive;
                    break;
                case ":protocol":
                    bit = 16;
                    this.protocol = value;
                    this.protocolSensitive = sensitive;
                    break;
                case ":status":
                    bit = 32;
                    this.statusSensitive = sensitive;
                    if (value.length() != 3) {
                        return invalid("invalid :status");
                    }
                    if (!asciiDigit(value.charAt(0)) || !asciiDigit(value.charAt(1)) || !asciiDigit(value.charAt(2))) {
                        return invalid("invalid :status");
                    }
                    this.status = (value.charAt(0) - '0') * 100 + (value.charAt(1) - '0') * 10 + value.charAt(2) - '0';
                    if (this.status < 100) {
                        if (!this.applicationHeaders) {
                            return invalid("invalid :status");
                        }
                        // RFC 9110 §15 applies the server error fallback to received responses.
                        this.status = HttpStatus.INTERNAL_SERVER_ERROR.code();
                    }
                    if (this.status == 101) {
                        return invalid("101 is not defined for HTTP/2");
                    }
                    break;
                default:
                    return invalid("undefined pseudo-header");
            }
            if ((this.pseudoFields & bit) != 0 || (this.request == (bit == 32))) {
                return invalid("duplicate pseudo-header or wrong message role");
            }

            this.pseudoFields |= bit;
            // The application gets pseudo-fields from the start-line and the explicit mappings.
            return !this.applicationHeaders;
        }

        this.regularSeen = true;
        switch (name) {
            case "connection":
            case "upgrade":
            case "keep-alive":
            case "proxy-connection":
            case "transfer-encoding":
                return invalid("connection-specific field");
            case "te":
                // Only discard this inert response field after syntax and pseudo-header order checks.
                boolean ignoreResponseTe = this.ignoreResponseTe && !this.request && !this.trailers;
                if (ignoreResponseTe && StringUtils.equalsIgnoreCase("trailers", value)) {
                    return false;
                }
                if (!this.request || this.trailers || !StringUtils.equalsIgnoreCase("trailers", value)) {
                    return invalid("TE is only allowed as trailers in request headers");
                }
                break;
            case "content-length":
                if (this.trailers) {
                    return invalid("Content-Length in trailers");
                }
                if (this.connectResponse && this.status >= 200 && this.status < 300) {
                    return true;
                }
                return contentLength(value);
            case "host":
                if (this.request && !this.trailers) {
                    if (this.host != null) {
                        return invalid("duplicate Host field");
                    }

                    try {
                        HttpUriUtils.validateHost(value);
                    } catch (HttpProtocolException e) {
                        return invalid(e.getMessage());
                    }
                    this.host = value;
                }
                break;
            case "cookie":
                this.mergeCookies |= this.cookieSeen;
                this.cookieSeen = true;
                break;
            case "expect":
                if (this.request && !this.trailers) {
                    this.expectContinue |= continueExpected(value);
                }
                break;
            default:
                break;
        }
        return true;
    }

    private static boolean continueExpected(String value) {
        int offset = 0;
        while (offset < value.length()) {
            while (offset < value.length() && (value.charAt(offset) == ',' || whitespace(value.charAt(offset)))) {
                offset++;
            }
            int start = offset;
            boolean quoted = false;

            while (offset < value.length()) {
                char ch = value.charAt(offset);
                if (ch == ',' && !quoted) {
                    break;
                }

                if (ch == '\\' && quoted && offset + 1 < value.length()) {
                    offset++;
                } else if (ch == '"') {
                    quoted = !quoted;
                }
                offset++;
            }
            int end = offset;
            while (end > start && whitespace(value.charAt(end - 1))) {
                end--;
            }
            if (end - start == 12 && value.regionMatches(true, start, "100-continue", 0, 12)) {
                return true;
            }
        }

        return false;
    }

    void finish() {
        if (this.error == null && !this.trailers) {
            if (this.request) {
                boolean classicConnect = StringUtils.equals("CONNECT", this.method) && this.protocol == null;
                boolean httpScheme = StringUtils.equalsIgnoreCase("http", this.scheme) || StringUtils.equalsIgnoreCase("https", this.scheme);
                if (!validToken(this.method)) {
                    invalid("missing or invalid :method");
                } else if (classicConnect) {
                    if (this.scheme != null || this.path != null || StringUtils.isEmpty(this.authority)) {
                        invalid("CONNECT requires :authority and omits :scheme and :path");
                    }
                } else if (!HttpUriUtils.isUriScheme(this.scheme) || this.path == null) {
                    invalid("missing or invalid :scheme or :path");
                } else if (StringUtils.isEmpty(this.path) ? httpScheme : !this.path.startsWith("/") && !(StringUtils.equals("OPTIONS", this.method) && StringUtils.equals("*", this.path))) {
                    invalid("invalid :path form");
                }
                if (this.error == null && this.authority != null) {
                    try {
                        HttpUriUtils.validateAuthority(this.authority, httpScheme, classicConnect);
                    } catch (HttpProtocolException e) {
                        invalid(e.getMessage());
                    }
                }
                // An incoming Host can repeat the request target using an equivalent spelling.
                boolean hasBothTargetFields = this.authority != null && this.host != null;
                if (this.error == null && hasBothTargetFields && !sameAuthority(this.authority, this.host, this.scheme)) {
                    invalid("Host conflicts with :authority");
                }
                if (this.protocol != null) {
                    boolean extendedConnectAllowed = this.extendedConnect && StringUtils.equals("CONNECT", this.method);
                    if (!extendedConnectAllowed || !validToken(this.protocol) || StringUtils.isEmpty(this.authority)) {
                        invalid("invalid or unnegotiated extended CONNECT");
                    }
                }
                if (this.error == null && this.path != null) {
                    try {
                        HttpUriUtils.validatePathAndQuery(this.path);
                    } catch (HttpProtocolException e) {
                        invalid(e.getMessage());
                    }
                }
            } else if (this.status == 0) {
                invalid("missing :status");
            }
        }
        if (this.error != null) {
            throw new HttpProtocolStreamException(this.streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: " + this.error);
        }
    }

    void finishPushPromise() {
        this.finish();
        boolean methodCannotBePushed = (!StringUtils.equals("GET", this.method) && !StringUtils.equals("HEAD", this.method));
        if (methodCannotBePushed || this.contentLength > 0 || StringUtils.isEmpty(this.authority)) {
            throw new HttpProtocolStreamException(this.streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: push requires a known safe, cacheable, content-free request with :authority");
        }
    }

    // Both inputs must already have passed authority/Host syntax validation.
    static boolean sameAuthority(String authority, String host, String scheme) {
        if (StringUtils.equals(authority, host)) {
            return true;
        }

        int start = authority.indexOf('@') + 1;
        int authorityEnd = hostEnd(authority, start);
        int hostEnd = hostEnd(host, 0);
        if (!sameHost(authority.substring(start, authorityEnd), host.substring(0, hostEnd))) {
            return false;
        }

        String defaultPort = StringUtils.equalsIgnoreCase("http", scheme) ? "80" : StringUtils.equalsIgnoreCase("https", scheme) ? "443" : null;
        String authorityPort = port(authority, authorityEnd, defaultPort);
        String hostPort = port(host, hostEnd, defaultPort);
        // No generic default exists for other schemes or classic CONNECT. Reject only known conflicts.
        return authorityPort == null || hostPort == null || StringUtils.equals(authorityPort, hostPort);
    }

    private static int hostEnd(String authority, int start) {
        if (start < authority.length() && authority.charAt(start) == '[') {
            return authority.indexOf(']', start) + 1;
        }

        int end = authority.indexOf(':', start);
        return end < 0 ? authority.length() : end;
    }

    private static String port(String authority, int hostEnd, String defaultPort) {
        int start = hostEnd + 1;
        if (start >= authority.length()) {
            return defaultPort;
        }

        while (start < authority.length() - 1 && authority.charAt(start) == '0') {
            start++;
        }

        return authority.substring(start);
    }

    private static boolean sameHost(String first, String second) {
        if (StringUtils.equalsIgnoreCase(first, second)) {
            return true;
        }

        if (first.startsWith("[") || second.startsWith("[")) {
            // Both authorities must be IP literals.
            if (!first.startsWith("[") || !second.startsWith("[") ||
                    // IPvFuture addresses use a different comparison.
                    first.charAt(1) == 'v' || first.charAt(1) == 'V' || second.charAt(1) == 'v' || second.charAt(1) == 'V') {
                return false;
            }
            try {
                // Both are already validated IPv6 literals. This API performs no name lookup for literals.
                return InetAddress.getByName(first).equals(InetAddress.getByName(second));
            } catch (UnknownHostException e) {
                return false;
            }
        }
        return StringUtils.equalsIgnoreCase(unescapeHost(first), unescapeHost(second));
    }

    static String unescapeHost(String host) {
        int percent = host.indexOf('%');
        if (percent < 0) {
            return host;
        }

        StringBuilder normalized = new StringBuilder(host.length()).append(host, 0, percent);
        for (int i = percent; i < host.length(); i++) {
            char ch = host.charAt(i);
            if (ch == '%') {
                int decoded = Character.digit(host.charAt(i + 1), 16) * 16 + Character.digit(host.charAt(i + 2), 16);
                if (alpha((char) decoded) || decoded >= '0' && decoded <= '9' || decoded == '-' || decoded == '.' || decoded == '_' || decoded == '~') {
                    normalized.append((char) decoded);
                    i += 2;
                    continue;
                }
            }
            normalized.append(ch);
        }

        return normalized.toString();
    }

    private boolean contentLength(String value) {
        int offset = 0;
        do {
            while (offset < value.length() && whitespace(value.charAt(offset))) {
                offset++;
            }
            int start = offset;
            long parsed = 0;

            while (offset < value.length() && value.charAt(offset) >= '0' && value.charAt(offset) <= '9') {
                int digit = value.charAt(offset++) - '0';
                if (parsed > (Long.MAX_VALUE - digit) / 10) {
                    return invalid("Content-Length overflow");
                }

                parsed = parsed * 10 + digit;
            }
            if (offset == start || (this.contentLength >= 0 && this.contentLength != parsed)) {
                return invalid("invalid or conflicting Content-Length");
            }

            this.normalizeContentLength |= this.contentLength >= 0;
            this.contentLength = parsed;
            while (offset < value.length() && whitespace(value.charAt(offset))) {
                offset++;
            }
            if (offset == value.length()) {
                return true;
            }
            if (value.charAt(offset++) != ',') {
                return invalid("invalid Content-Length");
            }
        } while (offset < value.length());

        return invalid("empty Content-Length element");
    }

    boolean hasInvalidFieldSyntax() {
        return this.invalidFieldSyntax;
    }

    private boolean invalidFieldSyntax(String reason) {
        this.invalidFieldSyntax = true;
        return this.invalid(reason);
    }

    private boolean invalid(String reason) {
        if (this.error == null) {
            this.error = reason;
        }
        return false;
    }

    static boolean validToken(String value) {
        if (StringUtils.isEmpty(value)) {
            return false;
        }

        for (int i = 0; i < value.length(); i++) {
            if (!token(value.charAt(i))) {
                return false;
            }
        }

        return true;
    }

    private static boolean token(char c) {
        return alpha(c) || asciiDigit(c) || "!#$%&'*+-.^_`|~".indexOf(c) >= 0;
    }

    private static boolean asciiDigit(char c) {
        return c >= '0' && c <= '9';
    }

    private static boolean alpha(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
    }

    private static boolean whitespace(char c) {
        return c == ' ' || c == '\t';
    }

    static boolean terminal(Object message) {
        // Full informational responses also implement LastHttpContent.
        return message instanceof LastHttpContent last && !last.isBad() && !informational(last);
    }

    static boolean informational(HttpObject message) {
        return message instanceof HttpResponse && ((HttpResponse) message).status().code() < 200;
    }
}
