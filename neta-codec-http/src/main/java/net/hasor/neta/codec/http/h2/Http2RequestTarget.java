/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpMethod;

/** Maps a validated HTTP/1 absolute-form target to HTTP/2 request control data. */
final class Http2RequestTarget {
    private final String scheme;
    private final String authority;
    private final String path;

    /** Splits a previously validated absolute-form target into its scheme, authority and path. */
    Http2RequestTarget(String uri, String method) {
        int colon = uri.indexOf(':');
        this.scheme = uri.substring(0, colon);
        String authority = null;
        int pathStart = colon + 1;
        if (uri.startsWith("//", pathStart)) {
            int authorityStart = pathStart + 2;
            pathStart = authorityStart;
            while (pathStart < uri.length() && uri.charAt(pathStart) != '/' && uri.charAt(pathStart) != '?') {
                pathStart++;
            }
            authority = uri.substring(authorityStart, pathStart);
        }

        String path = uri.substring(pathStart);
        if (StringUtils.equalsIgnoreCase("http", this.scheme) || StringUtils.equalsIgnoreCase("https", this.scheme)) {
            if (StringUtils.isEmpty(path)) {
                path = StringUtils.equals(HttpMethod.OPTIONS.name(), method) ? "*" : "/";
            } else if (path.charAt(0) == '?') {
                path = "/" + path;
            }
        }
        this.authority = authority;
        this.path = path;
    }

    String scheme() {
        return this.scheme;
    }

    String authority() {
        return this.authority;
    }

    String path() {
        return this.path;
    }
}
