/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package net.hasor.neta.codec.http.h3;
import java.net.InetAddress;
import java.net.UnknownHostException;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.QpackDecoder.FieldSink;

/**
 * 按 RFC 9114 第 4.2 节、第 4.3 节校验一个按顺序到达的字段区段，规则与 HTTP/2 相同，错误码是 H3_MESSAGE_ERROR。
 * <p>
 * 它作为 {@link FieldSink} 交给 QPACK 解码器：字段在加入结果之前被校验，语义错误不会打断连接共享的压缩状态。
 * 收到的字段里有问题时 {@link #finish()} 抛出 {@code HttpProtocolStreamException}；
 * 发送方向用同一个类在编码之前校验应用给出的字段，避免把格式错误的消息发到连接上。
 * <p>
 * 校验的内容：字段名称和值的字符、伪首部字段的角色和顺序、连接相关的字段、Content-Length、
 * 请求伪首部字段的完整性（包括 CONNECT）、extended CONNECT 是否经过协商。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see Http3ObjectDecoder
 * @see Http3ObjectEncoder
 */
final class Http3MessageFields implements FieldSink {
    private final long    streamId;
    private final boolean request;
    private final boolean trailers;
    private final boolean extendedConnect;

    private boolean regularSeen;
    private int     pseudoFields;
    private String  error;
    private String  host;
    private boolean cookieSeen;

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

    /** 字段区段里出现了多条 cookie 字段，交给应用之前要合并成一条。 */
    boolean mergeCookies;
    /** Content-Length 的值由多个相同的元素拼成，需要改写成单个值。 */
    boolean normalizeContentLength;

    /**
     * @param streamId 承载字段区段的 stream ID
     * @param request {@code true} 表示请求的字段区段，否则是响应的
     * @param trailers {@code true} 表示 trailer 区段，其中不能出现伪首部字段
     * @param extendedConnect 对端是否通过 SETTINGS_ENABLE_CONNECT_PROTOCOL 允许 extended CONNECT
     */
    Http3MessageFields(long streamId, boolean request, boolean trailers, boolean extendedConnect) {
        this.streamId = streamId;
        this.request = request;
        this.trailers = trailers;
        this.extendedConnect = extendedConnect;
    }

    /** 为这个字段区段准备承载它的对象：初始首部或者 trailer。 */
    DefaultHttpHeaders newHeaderBlock() {
        return this.trailers ? HttpObjectUtils.newTrailers() : HttpObjectUtils.newLastHeaders();
    }

    boolean isRequest() {
        return this.request;
    }

    boolean isTrailers() {
        return this.trailers;
    }

    @Override
    public boolean field(String name, String value, boolean sensitive, boolean staticName) {
        if (this.error != null) {
            return false;
        }
        boolean pseudo = name.startsWith(":");
        // Only names resolved from QPACK's fixed dictionary have known-valid syntax.
        if (!staticName) {
            if (name.length() == (pseudo ? 1 : 0)) {
                return invalid("empty field name");
            }
            for (int i = pseudo ? 1 : 0; i < name.length(); i++) {
                char c = name.charAt(i);
                if (!token(c) || (c >= 'A' && c <= 'Z')) {
                    return invalid("invalid or uppercase field name");
                }
            }
        }
        int length = value.length();
        if (length > 0 && (whitespace(value.charAt(0)) || whitespace(value.charAt(length - 1)))) {
            return invalid("invalid field value");
        }
        for (int i = 0; i < length; i++) {
            char c = value.charAt(i);
            if ((c < 32 && c != '\t') || c == 127 || c > 255) {
                return invalid("invalid field value");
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
                    if (value.length() != 3 || !asciiDigit(value.charAt(0)) || !asciiDigit(value.charAt(1)) || !asciiDigit(value.charAt(2)) || value.charAt(0) == '0') {
                        return invalid("invalid :status");
                    }
                    this.status = (value.charAt(0) - '0') * 100 + (value.charAt(1) - '0') * 10 + value.charAt(2) - '0';
                    if (this.status == 101) {
                        // RFC 9114 Section 4.5: HTTP/3 has no Upgrade mechanism.
                        return invalid("101 is not defined for HTTP/3");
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
            return false;
        }

        this.regularSeen = true;
        switch (name) {
            case "connection":
            case "upgrade":
            case "keep-alive":
            case "proxy-connection":
            case "transfer-encoding":
                // RFC 9114 Section 4.2: connection-specific fields make the message malformed.
                return invalid("connection-specific field");
            case "te":
                // RFC 9114 Section 4.2: TE may appear in a request header, and only as "trailers".
                if (!this.request || this.trailers || !StringUtils.equalsIgnoreCase("trailers", value)) {
                    return invalid("TE is only allowed as trailers in request headers");
                }
                break;
            case "content-length":
                if (this.trailers) {
                    return invalid("Content-Length in trailers");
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
                // RFC 9114 Section 4.2.1: several cookie field lines are joined with "; ".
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

    /** 字段区段结束：检查必需的伪首部字段，不合法时抛出 stream 错误。 */
    @Override
    public void finish() {
        if (this.error == null && !this.trailers) {
            if (this.request) {
                this.finishRequest();
            } else if (this.status == 0) {
                invalid("missing :status");
            }
        }
        this.raise();
    }

    private void finishRequest() {
        boolean classicConnect = StringUtils.equals("CONNECT", this.method) && this.protocol == null;
        boolean httpScheme = StringUtils.equalsIgnoreCase("http", this.scheme) || StringUtils.equalsIgnoreCase("https", this.scheme);
        if (!validToken(this.method)) {
            invalid("missing or invalid :method");
        } else if (classicConnect) {
            // RFC 9114 Section 4.4: CONNECT carries :authority and omits :scheme and :path.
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
            // RFC 8441: extended CONNECT needs the setting and the CONNECT method.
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
    }

    /** 记录到的第一个问题变成 stream 错误。 */
    private void raise() {
        if (this.error != null) {
            throw new HttpProtocolStreamException(this.streamId, Http3ErrorCode.H3_MESSAGE_ERROR, "HTTP/3: " + this.error);
        }
    }

    /**
     * 被承诺的请求是否适合推送：RFC 9114 第 4.6 节只允许安全、不带内容的请求，
     * 客户端收到这样的承诺之外的情况时 SHOULD 发出 CANCEL_PUSH。
     */
    boolean isPushable() {
        boolean safe = StringUtils.equals("GET", this.method) || StringUtils.equals("HEAD", this.method);
        return safe && this.contentLength <= 0 && StringUtils.isNotEmpty(this.authority);
    }

    boolean isConnect() {
        return StringUtils.equals("CONNECT", this.method);
    }

    boolean isExtendedConnect() {
        return this.isConnect() && this.protocol != null;
    }

    /** 记录到的第一个问题；字段区段合法时为 {@code null}。 */
    String error() {
        return this.error;
    }

    boolean isInformational() {
        return !this.request && this.status >= 100 && this.status < 200;
    }

    boolean isClassicConnect() {
        return isConnect() && this.protocol == null;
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
            if (!first.startsWith("[") || !second.startsWith("[")
                    // IPvFuture addresses use a different comparison.
                    || first.charAt(1) == 'v' || first.charAt(1) == 'V' || second.charAt(1) == 'v' || second.charAt(1) == 'V') {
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
}
