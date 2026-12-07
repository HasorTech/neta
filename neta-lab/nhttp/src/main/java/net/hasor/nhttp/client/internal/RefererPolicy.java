/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.client.internal;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpBadRequestException;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpHeaderUtils;
import net.hasor.nhttp.request.Request;

/** Applies the user-agent Referer rules to outbound request headers. */
public final class RefererPolicy {
    private RefererPolicy() {
    }

    public static Map<String, List<String>> outboundHeaders(Request request) throws IOException {
        Map<String, List<String>> headers = request.allHeaders();
        List<String> referers = request.headers(HttpHeaderNames.REFERER);
        if (referers.isEmpty()) {
            return headers;
        }
        if (referers.size() > 1) {
            throw new IOException("Referer must have a single field value");
        }

        String sourceScheme;
        try {
            sourceScheme = HttpHeaderUtils.validateRefererAndGetScheme(StringUtils.strip(referers.get(0), " \t"));
        } catch (HttpBadRequestException failure) {
            throw new IOException("Referer " + failure.getMessage(), failure);
        }
        boolean secureSource = StringUtils.equalsIgnoreCase("https", sourceScheme) || StringUtils.equalsIgnoreCase("wss", sourceScheme);
        String targetScheme = request.getUri().getScheme();
        boolean unsecuredTarget = StringUtils.equalsIgnoreCase("http", targetScheme) || StringUtils.equalsIgnoreCase("ws", targetScheme);
        if (!secureSource || !unsecuredTarget) {
            return headers;
        }

        // RFC 9110 §10.1.3 prohibits sending a secure source over an unsecured request.
        Map<String, List<String>> outbound = new LinkedHashMap<>(headers);
        outbound.keySet().removeIf(name -> StringUtils.equalsIgnoreCase(HttpHeaderNames.REFERER, name));
        return outbound;
    }
}
