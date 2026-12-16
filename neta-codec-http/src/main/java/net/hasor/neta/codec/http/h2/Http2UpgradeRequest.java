/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.Locale;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.*;

/** Converts the HTTP/1 request accepted by the h2c server into the request on stream 1. */
final class Http2UpgradeRequest {
    private Http2UpgradeRequest() {
    }

    static void promote(FullHttpRequest request) {
        removeH2cUpgradeHeaders(request);
        promoteRequestTarget(request);
        request.protocolVersion(HttpVersion.HTTP_2_0);
        request.streamId(1);
    }

    /** Removes HTTP/1 hop-by-hop fields from the request promoted by an h2c upgrade. */
    private static void removeH2cUpgradeHeaders(HttpHeaders headers) {
        for (String option : HttpHeaderUtils.connectionOptions(headers)) {
            // Host is the authority mapping for the already received request.
            if (!StringUtils.equals(HttpHeaderNames.HOST, option)) {
                headers.removeHeader(option);
            }
        }
        headers.removeHeader(HttpHeaderNames.CONNECTION);
        headers.removeHeader(HttpHeaderNames.UPGRADE);
        headers.removeHeader(HttpHeaderNames.HTTP2_SETTINGS);
        headers.removeHeader(HttpHeaderNames.KEEP_ALIVE);
        headers.removeHeader(HttpHeaderNames.PROXY_CONNECTION);
        headers.removeHeader(HttpHeaderNames.TRANSFER_ENCODING);
        headers.removeHeader(HttpHeaderNames.EXPECT);
        headers.removeHeader(HttpHeaderNames.TE);
    }

    private static void promoteRequestTarget(FullHttpRequest request) {
        if (HttpMethod.CONNECT.equals(request.method())) {
            return;
        }

        String target = request.uri();
        if (target.startsWith("/") || StringUtils.equals(target, "*")) {
            if (request.scheme() == null) {
                request.scheme("http");
            }
            return;
        }

        // The HTTP/1 decoder has already validated the absolute URI. Its authority takes precedence over Host.
        Http2RequestTarget absolute = new Http2RequestTarget(target, request.method().name());
        request.uri(absolute.path());
        request.scheme(StringUtils.lowerCase(absolute.scheme(), Locale.ROOT));
        request.setHeader(HttpHeaderNames.HOST, StringUtils.defaultString(absolute.authority()));
    }
}
