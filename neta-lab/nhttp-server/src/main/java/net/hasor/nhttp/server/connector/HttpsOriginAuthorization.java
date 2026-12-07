/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.io.IOException;
import java.net.URI;
import java.security.cert.Certificate;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import net.hasor.cobble.JsseUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeRequest;
import net.hasor.neta.codec.ssl.SslContext;

final class HttpsOriginAuthorization {
    private HttpsOriginAuthorization() {
    }

    static boolean accepts(ProtoContext context, boolean secure, HttpRequest request, HttpHeaders headers) {
        boolean multiplexed = request.protocolVersion().majorVersion() >= 2;
        // Classic CONNECT names the tunnel destination, not this TLS endpoint's origin.
        if (HttpMethod.CONNECT.equals(request.method()) && (!multiplexed || headers == null || !headers.containsHeader(HttpHeaderNames.PSEUDO_PROTOCOL))) {
            return true;
        }

        return accepts(context, secure, multiplexed, request.scheme(), request.uri(), headers == null ? null : headers.getString(HttpHeaderNames.HOST));
    }

    static boolean accepts(ProtoContext context, boolean secure, WebSocketHandshakeRequest request) {
        HttpVersion version = request.protocolVersion();
        return version != null && accepts(context, secure, version.majorVersion() >= 2, request.scheme(), request.requestPath(), request.header(HttpHeaderNames.HOST));
    }

    private static boolean accepts(ProtoContext context, boolean secure, boolean multiplexed, String scheme, String target, String authority) {
        try {
            boolean https;
            if (multiplexed) {
                https = StringUtils.equalsIgnoreCase("https", scheme);
            } else if (target != null && !target.startsWith("/") && !StringUtils.equals(target, "*")) {
                // Preserve the codec's wider URI grammar for non-HTTPS schemes.
                if (!target.regionMatches(true, 0, "https:", 0, 6)) {
                    return true;
                }

                authority = URI.create(target).getRawAuthority();
                https = true;
            } else {
                https = secure;
            }

            if (!https) {
                return true;
            }
            if (!secure || StringUtils.isEmpty(StringUtils.trim(authority))) {
                return false;
            }

            SslContext ssl = context.context(SslContext.class);
            if (ssl == null || !ssl.isReady()) {
                return false;
            }

            URI origin = URI.create("https://" + authority.trim());
            // An origin allows an authority but no user info, query, fragment or path.
            if (origin.getRawUserInfo() != null || origin.getRawQuery() != null || origin.getRawFragment() != null || StringUtils.isNotEmpty(origin.getRawPath())) {
                return false;
            }

            String host = origin.getHost();
            if (host == null) {
                // Split before unescaping: encoded delimiters cannot become port or userinfo boundaries.
                String rawHost = origin.getRawAuthority();
                if (rawHost == null) {
                    return false;
                }

                int port = rawHost.indexOf(':');
                if (port >= 0) {
                    rawHost = rawHost.substring(0, port);
                }
                host = URI.create("https://" + rawHost).getAuthority();
            }

            Certificate[] certificates = ssl.getLocalCertificates();
            return certificates.length > 0 && certificates[0] instanceof X509Certificate && JsseUtils.matchesCertificateIdentity((X509Certificate) certificates[0], host);
        } catch (IOException | CertificateParsingException | IllegalArgumentException e) {
            return false;
        }
    }
}
