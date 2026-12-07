/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.connector;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoExceptionHolder;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.*;

/**
 * IO-thread handler that responds to plaintext HTTP requests arriving on the HTTPS
 * port with a {@code 301 Moved Permanently} redirect to the same URL using the
 * {@code https} scheme. Absolute targets for HTTPS or other schemes are rejected
 * with {@code 421 Misdirected Request}; this plaintext entry point does not serve those origins.
 *
 * <p>This handler is inserted into the <em>plaintext</em> branch of the TLS-detect
 * routing in {@link PipelineFactory}. It operates directly on the {@link HttpObject}
 * stream (no aggregator required) — only the {@link HttpRequest} headers are needed
 * to construct the redirect URL. Subsequent {@link HttpContent} chunks are released
 * without processing.</p>
 *
 * @author 赵永春 (zyc@hasor.net)
 */
class HttpsRedirectHandler implements ProtoHandler<HttpObject, Object> {
    private final String      serverName;
    private       HttpRequest pendingRequest;
    private       HttpHeaders pendingHeaders;

    HttpsRedirectHandler(String serverName) {
        this.serverName = serverName;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
        while (src.hasMore()) {
            HttpObject msg = src.takeMessage();
            try {
                if (msg instanceof FullHttpRequest request) {
                    clearPending();
                    sendRedirect(ctx, request, request);
                } else if (msg instanceof HttpRequest request) {
                    clearPending();
                    this.pendingHeaders = new DefaultHttpHeaders();
                    this.pendingRequest = request;
                    msg = null;
                } else if (msg instanceof HttpHeaders headers && this.pendingRequest != null) {
                    this.pendingHeaders.appendHeaders(headers);
                    if (msg instanceof LastHttpHeaders) {
                        // Sending may synchronously close the channel and reenter onClose.
                        HttpRequest request = this.pendingRequest;
                        HttpHeaders complete = this.pendingHeaders;
                        this.pendingRequest = null;
                        this.pendingHeaders = null;

                        try {
                            sendRedirect(ctx, request, complete);
                        } finally {
                            request.release();
                            complete.release();
                        }
                    }
                }
            } finally {
                if (msg != null) {
                    msg.release();
                }
            }
        }
        return ProtoStatus.Stop;
    }

    private void sendRedirect(ProtoContext ctx, HttpRequest request, HttpHeaders headers) {
        String redirectUrl = redirectTarget(request, headers);
        HttpStatus status = redirectUrl == null ? HttpStatus.MISDIRECTED_REQUEST : HttpStatus.MOVED_PERMANENTLY;
        String bodyText = redirectUrl == null ? "<html><body><h1>421 Misdirected Request</h1></body></html>" : "<html><body><h1>301 Moved Permanently</h1>" + "<p>Redirecting to <a href=\"" + htmlEscape(redirectUrl) + "\">" + htmlEscape(redirectUrl) + "</a></p></body></html>";
        ByteBuf content = ByteBuf.wrap(bodyText.getBytes(StandardCharsets.UTF_8));

        DefaultFullHttpResponse response = new DefaultFullHttpResponse(request.protocolVersion(), status, content);
        if (redirectUrl != null) {
            response.setHeader(HttpHeaderNames.LOCATION, redirectUrl);
        }
        response.setHeader(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.TEXT_HTML + "; charset=UTF-8");
        response.setHeader(HttpHeaderNames.CONTENT_LENGTH, String.valueOf(content.readableBytes()));
        response.setHeader(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
        if (StringUtils.isNotEmpty(this.serverName)) {
            response.setHeader(HttpHeaderNames.SERVER, this.serverName);
        }

        ctx.sendEncoded(response).onFinal(f -> ctx.getChannel().close());
    }

    private static String redirectTarget(HttpRequest request, HttpHeaders headers) {
        String target = request.uri();
        if (HttpMethod.CONNECT.equals(request.method())) {
            return "https://" + target;
        }
        if (!target.startsWith("/") && !StringUtils.equals(target, "*")) {
            // The codec validated the absolute URI. Replace only its scheme, preserving raw escapes and IP literals.
            return target.regionMatches(true, 0, "http://", 0, 7) ? "https:" + target.substring(5) : null;
        }

        String host = headers != null ? headers.getString(HttpHeaderNames.HOST) : null;
        if (StringUtils.isEmpty(host)) {
            host = "localhost";
        }
        return "https://" + host + (StringUtils.equals(target, "*") ? "" : target);
    }

    @Override
    public ProtoStatus onError(ProtoContext ctx, Throwable e, ProtoExceptionHolder eh) {
        clearPending();
        ctx.getChannel().close();
        eh.clear();
        return ProtoStatus.Stop;
    }

    @Override
    public void onClose(ProtoContext context) {
        clearPending();
    }

    private void clearPending() {
        HttpRequest request = this.pendingRequest;
        HttpHeaders headers = this.pendingHeaders;
        this.pendingRequest = null;
        this.pendingHeaders = null;

        if (request != null) {
            request.release();
        }
        if (headers != null) {
            headers.release();
        }
    }

    private static String htmlEscape(String text) {
        if (text == null) {
            return "";
        }
        return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
    }
}
