/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.connector;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.net.SocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.*;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.codec.http.HttpBadRequestException;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.neta.codec.http.cookie.Cookie;
import net.hasor.neta.codec.http.multipart.FileUpload;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeEvent;
import net.hasor.nhttp.server.HttpSession;
import net.hasor.nhttp.server.ServletRequest;
import net.hasor.nhttp.server.SessionManager;

/**
 * A read-only {@link ServletRequest} adapter for the WebSocket handshake upgrade request.
 *
 * <p>Created by the container layer when processing
 * {@link RequestDispatchCallback#onWebSocketOpen} and passed to the application's
 * {@link net.hasor.nhttp.server.WebSocketHandler} via
 * {@link net.hasor.nhttp.server.WebSocketSession#getUpgradeRequest()}.</p>
 *
 * <p>Only the request metadata available from the {@link WebSocketHandshakeEvent}
 * is exposed: method, HTTP version, target scheme, URI, Host, Origin, and query parameters.
 * Missing opening metadata is not inferred from the WebSocket stream identifier.
 * Body methods return empty
 * results; file upload and multipart are not supported.</p>
 *
 * @author 赵永春 (zyc@hasor.net)
 */
public class HandshakeRequest implements ServletRequest {
    private final WebSocketHandshakeEvent   handshakeEvent;
    private final NetChannel                channel;
    private final boolean                   secure;
    private final SessionManager            sessionManager;
    private final Map<String, Object>       attributes = new LinkedHashMap<>();
    private       Map<String, List<String>> parameterMap;
    private       HttpSession               session;
    private final String                    requestPath;
    private final String                    queryString;
    private final String                    targetScheme;
    private final String                    targetAuthority;

    public HandshakeRequest(WebSocketHandshakeEvent handshakeEvent, NetChannel channel, boolean secure, SessionManager sessionManager) {
        this.handshakeEvent = handshakeEvent;
        this.channel = channel;
        this.secure = secure;
        this.sessionManager = sessionManager;

        String target = handshakeEvent.requestPath();
        String scheme = handshakeEvent.requestScheme();
        String authority = handshakeEvent.requestHost();
        int pathStart = 0;
        HttpVersion version = handshakeEvent.requestProtocolVersion();
        boolean notOriginForm = target != null && !target.startsWith("/");
        if (notOriginForm && version != null && version.majorVersion() == 1) {
            int schemeEnd = target.indexOf(':');
            if (schemeEnd > 0) {
                scheme = target.substring(0, schemeEnd);
                pathStart = schemeEnd + 1;
                // The codec validates the target, including IPvFuture not supported by java.net.URI.
                if (target.startsWith("//", pathStart)) {
                    int authorityStart = pathStart + 2;
                    pathStart = authorityStart;
                    while (pathStart < target.length() && target.charAt(pathStart) != '/' && target.charAt(pathStart) != '?')
                        pathStart++;
                    authority = target.substring(authorityStart, pathStart);
                }
            }
        }

        this.targetScheme = scheme == null ? null : StringUtils.lowerCase(scheme, Locale.ROOT);
        this.targetAuthority = authority;
        int query = target == null ? -1 : target.indexOf('?', pathStart);
        String path = target == null ? null : target.substring(pathStart, query < 0 ? target.length() : query);
        this.requestPath = StringUtils.equals("", path) && (StringUtils.equalsIgnoreCase("http", this.targetScheme) || StringUtils.equalsIgnoreCase("https", this.targetScheme)) ? "/" : path;
        this.queryString = query < 0 ? null : target.substring(query + 1);
    }

    @Override
    public String getMethod() {
        HttpMethod method = this.handshakeEvent.requestMethod();
        return method == null ? null : method.name();
    }

    @Override
    public String getRequestURI() {
        return this.handshakeEvent.requestPath();
    }

    @Override
    public String getRequestPath() {
        return this.requestPath;
    }

    @Override
    public String getQueryString() {
        return this.queryString;
    }

    @Override
    public String getProtocol() {
        HttpVersion version = this.handshakeEvent.requestProtocolVersion();
        return version == null ? null : version.text();
    }

    @Override
    public String getScheme() {
        if (this.targetScheme != null) {
            return this.targetScheme;
        }

        HttpVersion version = this.handshakeEvent.requestProtocolVersion();
        return version != null && version.majorVersion() == 1 ? this.secure ? "https" : "http" : null;
    }

    @Override
    public boolean isSecure() {
        return this.secure;
    }

    @Override
    public String getHeader(String name) {
        if (StringUtils.equalsIgnoreCase(HttpHeaderNames.HOST, name)) {
            return this.handshakeEvent.requestHost();
        }
        if (StringUtils.equalsIgnoreCase(HttpHeaderNames.ORIGIN, name)) {
            return this.handshakeEvent.requestOrigin();
        }

        return null;
    }

    @Override
    public List<String> getHeaders(String name) {
        String value = getHeader(name);
        return value == null ? Collections.emptyList() : Collections.singletonList(value);
    }

    @Override
    public Iterable<String> getHeaderNames() {
        List<String> names = new ArrayList<>();
        if (this.handshakeEvent.requestHost() != null) {
            names.add(HttpHeaderNames.HOST);
        }
        if (this.handshakeEvent.requestOrigin() != null) {
            names.add(HttpHeaderNames.ORIGIN);
        }
        return names;
    }

    @Override
    public int getIntHeader(String name, int defaultValue) {
        String value = getHeader(name);
        if (value == null) {
            return defaultValue;
        }

        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    @Override
    public String getContentType() {
        return null;
    }

    @Override
    public long getContentLength() {
        return 0;
    }

    @Override
    public String getParameter(String name) {
        List<String> values = getParameterValues(name);
        return values.isEmpty() ? null : values.get(0);
    }

    @Override
    public List<String> getParameterValues(String name) {
        List<String> values = getParameterMap().get(name);
        return values == null ? Collections.emptyList() : values;
    }

    @Override
    public Map<String, List<String>> getParameterMap() {
        if (this.parameterMap == null) {
            this.parameterMap = new LinkedHashMap<>();

            String qs = getQueryString();
            if (StringUtils.isNotEmpty(qs)) {
                for (String pair : qs.split("&")) {
                    if (StringUtils.isEmpty(pair)) {
                        continue;
                    }

                    int eq = pair.indexOf('=');
                    String key = decodeUrl(eq >= 0 ? pair.substring(0, eq) : pair);
                    String val = decodeUrl(eq >= 0 ? pair.substring(eq + 1) : "");
                    this.parameterMap.computeIfAbsent(key, k -> new ArrayList<>()).add(val);
                }
            }
        }
        return Collections.unmodifiableMap(this.parameterMap);
    }

    @Override
    public List<Cookie> getCookies() {
        return Collections.emptyList();
    }

    @Override
    public Cookie getCookie(String name) {
        return null;
    }

    @Override
    public boolean isMultipart() {
        return false;
    }

    @Override
    public List<FileUpload> getFileUploads() {
        return Collections.emptyList();
    }

    @Override
    public FileUpload getFileUpload(String fieldName) {
        return null;
    }

    @Override
    public ByteBuf getBody() {
        return ByteBuf.EMPTY;
    }

    @Override
    public InputStream getBodyAsStream() {
        return new ByteArrayInputStream(new byte[0]);
    }

    @Override
    public String getBodyAsString() {
        return "";
    }

    @Override
    public String getBodyAsString(String charset) {
        return "";
    }

    @Override
    public HttpSession getSession(boolean create) {
        if (this.session != null && this.session.isValid()) {
            return this.session;
        }
        if (this.sessionManager == null) {
            return null;
        }
        if (!create) {
            return null;
        }

        this.session = this.sessionManager.createSession();
        return this.session;
    }

    @Override
    public HttpSession getSession() {
        return getSession(true);
    }

    @Override
    public SocketAddress getRemoteAddress() {
        return this.channel.getRemoteAddr();
    }

    @Override
    public SocketAddress getLocalAddress() {
        return this.channel.getLocalAddr();
    }

    @Override
    public String getHost() {
        String authority = authority();
        if (StringUtils.isEmpty(authority)) {
            return authority;
        }

        return authority.substring(0, hostEnd(authority));
    }

    @Override
    public int getPort() {
        String authority = authority();
        if (StringUtils.isNotEmpty(authority)) {
            int end = hostEnd(authority);
            if (end + 1 < authority.length()) {
                try {
                    return Integer.parseInt(authority, end + 1, authority.length(), 10);
                } catch (NumberFormatException failure) {
                    throw new HttpBadRequestException("handshake port exceeds the supported integer range", failure);
                }
            }
        }

        String scheme = getScheme();
        return StringUtils.equalsIgnoreCase("https", scheme) ? 443 : StringUtils.equalsIgnoreCase("http", scheme) ? 80 : -1;
    }

    private String authority() {
        return StringUtils.trim(this.targetAuthority);
    }

    private static int hostEnd(String authority) {
        if (authority.charAt(0) == '[') {
            int end = authority.indexOf(']');
            if (end < 0 || end + 1 < authority.length() && authority.charAt(end + 1) != ':') {
                throw new HttpBadRequestException("invalid handshake authority IP literal");
            }

            return end + 1;
        }

        int colon = authority.indexOf(':');
        return colon < 0 ? authority.length() : colon;
    }

    @Override
    public Object getAttribute(String name) {
        return this.attributes.get(name);
    }

    @Override
    public void setAttribute(String name, Object value) {
        if (value == null) {
            this.attributes.remove(name);
        } else {
            this.attributes.put(name, value);
        }
    }

    @Override
    public void removeAttribute(String name) {
        this.attributes.remove(name);
    }

    private static String decodeUrl(String value) {
        try {
            return URLDecoder.decode(value, StandardCharsets.UTF_8);
        } catch (Exception e) {
            return value;
        }
    }
}
