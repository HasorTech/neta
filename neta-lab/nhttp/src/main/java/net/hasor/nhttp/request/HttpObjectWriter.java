/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.request;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.SoUtils;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.headers.HttpDate;
import net.hasor.nhttp.client.internal.RefererPolicy;

/**
 * Writes a {@link Request} as a HTTP/1.x style object stream.
 * <p>
 * The writer follows a small set of HTTP/1.x serialization policies so the outbound
 * object sequence remains deterministic for both builder callers and tests:
 * <ul>
 * <li>Always emit request line, then headers, then one or more content objects.</li>
 * <li>Use the target URI for authority and auto-populate {@code Content-Type} when absent.</li>
 * <li>Use {@code nhttp} as the default {@code User-Agent}. A single empty value suppresses it.</li>
 * <li>Auto-populate {@code Content-Length} for a supplied body with known length and for body-less POST, PUT, and PATCH requests.</li>
 * <li>Use {@code Transfer-Encoding: chunked} for unknown-length bodies when HTTP/1.1 support is known.</li>
 * <li>Send {@code Connection: close} for single-exchange HTTP/1.x clients.</li>
 * </ul>
 * This keeps HTTP/1.0 behavior conservative while still allowing HTTP/1.1 requests to use
 * the common persistent-connection and chunked-transfer defaults defined by RFC 9112.
 * @author 赵永春 (zyc@hasor.net)
 */
public class HttpObjectWriter implements HttpWriter {
    private final boolean persistentConnection;

    public HttpObjectWriter() {
        this(true);
    }

    private HttpObjectWriter(boolean persistentConnection) {
        this.persistentConnection = persistentConnection;
    }

    /** Creates a writer for a client that closes the connection after one exchange. */
    public static HttpObjectWriter singleExchange() {
        return new HttpObjectWriter(false);
    }

    /**
     * Serializes the request into an HTTP/1.x object stream.
     * <p>
     * During this step the writer applies the RFC-facing rules that are implicit in the higher-level
     * request model:
     * <ul>
     * <li>The request-target uses origin-form for ordinary requests, authority-form for classic
     * CONNECT, or asterisk-form for server-wide OPTIONS, following RFC 9112 Section 3.2.</li>
     * <li>The writer derives HTTP/1 {@code Host} and HTTP/2 {@code :authority} from the request URI.</li>
     * <li>When the caller leaves framing unspecified, the writer follows RFC 9110 Section 8.6:
     * it emits {@code Content-Length} for a supplied body of known length and for an empty request
     * using a method that defines content semantics.</li>
     * <li>If the body length is unknown and HTTP/1.1 is explicitly selected, the writer uses
     * {@code Transfer-Encoding: chunked} unless the caller supplied framing headers. HTTP/1.x
     * without chunked framing and HTTP/2 use the buffered body length.</li>
     * <li>When the caller did not set {@code Connection}, a writer for persistent connections
     * retains the protocol version's keep-alive default.</li>
     * </ul>
     */
    @Override
    public HttpObject[] write(Request request, HttpVersion version) throws IOException {
        return this.write(request, version, true);
    }

    /**
     * Serializes a request with the caller's knowledge of the peer's protocol support.
     * Before HTTP/1.1 support is confirmed, RFC 9112 Section 6.1 requires framing the
     * prepared HTTP/1.x body without a transfer coding.
     */
    public HttpObject[] write(Request request, HttpVersion version, boolean peerSupportsHttp11) throws IOException {
        if (request == null) {
            throw new IllegalArgumentException("request must not be null");
        }
        if (version == null) {
            throw new IllegalArgumentException("version must not be null");
        }

        boolean http1 = version.majorVersion() == 1;
        boolean canSendTransferEncoding = http1 && version.minorVersion() >= 1 && peerSupportsHttp11;
        boolean hasTransferEncoding = request.containsHeader(HttpHeaderNames.TRANSFER_ENCODING);
        boolean hasContentLength = request.containsHeader(HttpHeaderNames.CONTENT_LENGTH);
        if (http1 && !canSendTransferEncoding && hasTransferEncoding) {
            throw new IOException("Transfer-Encoding requires confirmed HTTP/1.1 support");
        }

        checkIfRange(request);
        Map<String, List<String>> outboundHeaders = RefererPolicy.outboundHeaders(request);
        if (http1 || HttpVersion.HTTP_2_0.equals(version)) {
            outboundHeaders = normalizeOutboundFields(outboundHeaders);
        }
        PreparedBody prepared = request.body().prepare();
        DefaultLastHttpHeaders headers = null;
        DefaultHttpRequest requestLine = null;

        try {
            headers = new DefaultLastHttpHeaders();
            if (http1) {
                headers.addHeader(HttpHeaderNames.HOST, request.targetAuthority());
            }
            for (Map.Entry<String, List<String>> entry : outboundHeaders.entrySet()) {
                if (http1 && StringUtils.equalsIgnoreCase(HttpHeaderNames.HOST, entry.getKey())) {
                    continue;
                }
                for (String value : entry.getValue()) {
                    headers.addHeader(entry.getKey(), value);
                }
            }

            boolean http2 = HttpVersion.HTTP_2_0.equals(version);
            if (http1 || http2) {
                HttpHeaderUtils.applyDefaultUserAgent(headers, "nhttp");
            }

            boolean classicConnect = HttpMethod.CONNECT.equals(request.method()) && !(http2 && headers.containsHeader(HttpHeaderNames.PSEUDO_PROTOCOL));
            requestLine = new DefaultHttpRequest(version, request.method(), request.requestTarget(classicConnect));
            if (!classicConnect) {
                requestLine.scheme(request.getUri().getScheme());
            }
            if (http2 && !classicConnect) {
                // Direct requests derive their target scheme from the URI, not forwarding metadata.
                headers.setHeader(HttpHeaderNames.PSEUDO_SCHEME, request.getUri().getScheme());
            }
            if (http2) {
                headers.removeHeader(HttpHeaderNames.HOST);
                headers.setHeader(HttpHeaderNames.PSEUDO_AUTHORITY, classicConnect ? requestLine.uri() : request.targetAuthority());
            } else if (!http1) {
                headers.setHeader(HttpHeaderNames.HOST, request.targetAuthority());
            }
            if (!headers.containsHeader(HttpHeaderNames.CONTENT_TYPE) && StringUtils.isNotBlank(prepared.defaultContentType())) {
                headers.addHeader(HttpHeaderNames.CONTENT_TYPE, prepared.defaultContentType());
            }
            if (!hasTransferEncoding && !hasContentLength) {
                if (prepared.hasKnownLength()) {
                    if (request.hasExplicitBody() || expectsContent(request.method())) {
                        headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, String.valueOf(prepared.contentLength()));
                    }
                } else if (canSendTransferEncoding) {
                    headers.addHeader(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);
                } else if (http1 || http2) {
                    headers.addHeader(HttpHeaderNames.CONTENT_LENGTH, String.valueOf(prepared.bufferedLength()));
                }
            }
            if (http1) {
                this.writeConnectionHeader(headers, version);
            }
            boolean supportsContinue = (http1 || http2);
            if (supportsContinue && HttpHeaderUtils.hasContinueExpectation(headers) && prepared.bufferedLength() == 0) {
                throw new IOException("100-continue requires request content");
            }

            ArrayList<HttpObject> httpObjects = new ArrayList<>();
            httpObjects.add(requestLine);
            httpObjects.add(headers);

            List<ByteBuf> parts = prepared.parts();
            if (parts.isEmpty()) {
                httpObjects.add(new DefaultLastHttpContent(ByteBuf.EMPTY));
            } else {
                for (int i = 0; i < parts.size(); i++) {
                    ByteBuf part = parts.get(i);
                    if (i + 1 == parts.size()) {
                        httpObjects.add(new DefaultLastHttpContent(part == null ? ByteBuf.EMPTY : part));
                    } else {
                        httpObjects.add(new DefaultHttpContent(part == null ? ByteBuf.EMPTY : part));
                    }
                }
            }
            return httpObjects.toArray(new HttpObject[0]);
        } catch (IOException | RuntimeException | Error failure) {
            SoUtils.release(headers);
            SoUtils.release(requestLine);
            // Until return, each prepared reference is still owned here, even if wrapped in content.
            ContentBodySupport.releaseOnFailure(prepared.parts(), failure);
            throw failure;
        }
    }

    private static boolean expectsContent(HttpMethod method) {
        return HttpMethod.POST.equals(method) || HttpMethod.PUT.equals(method) || HttpMethod.PATCH.equals(method);
    }

    private static Map<String, List<String>> normalizeOutboundFields(Map<String, List<String>> headers) throws IOException {
        Map<String, List<String>> normalized = headers;
        for (Map.Entry<String, List<String>> field : headers.entrySet()) {
            String name = field.getKey();
            if (StringUtils.equalsIgnoreCase(HttpHeaderNames.IF_MATCH, name) || StringUtils.equalsIgnoreCase(HttpHeaderNames.IF_NONE_MATCH, name)) {
                if (!HttpHeaderUtils.isValidEntityTagCondition(field.getValue())) {
                    throw new IOException(name + " requires a wildcard or a list of entity tags");
                }
                continue;
            }
            List<String> values = field.getValue();
            String formatted;
            if (StringUtils.equalsIgnoreCase(HttpHeaderNames.IF_MODIFIED_SINCE, name) || StringUtils.equalsIgnoreCase(HttpHeaderNames.IF_UNMODIFIED_SINCE, name)) {
                formatted = normalizeConditionalDate(name, values);
            } else if (StringUtils.equalsIgnoreCase(HttpHeaderNames.MAX_FORWARDS, name)) {
                formatted = normalizeMaxForwards(values);
            } else {
                continue;
            }

            // Write canonical field values without changing the caller's Request.
            String original = values.get(0);
            if (!StringUtils.equals(original, formatted)) {
                if (normalized == headers) {
                    normalized = new LinkedHashMap<>(headers);
                }
                normalized.put(name, List.of(formatted));
            }
        }
        return normalized;
    }

    private static String normalizeConditionalDate(String name, List<String> values) throws IOException {
        if (values.size() != 1) {
            throw new IOException(name + " requires exactly one HTTP-date");
        }

        HttpDate date = HttpDate.parse(values.get(0));
        if (date == null) {
            throw new IOException(name + " requires a valid HTTP-date");
        }
        return date.formatImfFixdate();
    }

    private static String normalizeMaxForwards(List<String> values) throws IOException {
        if (values.size() != 1) {
            throw new IOException("Max-Forwards requires one decimal value");
        }

        String value = HttpHeaderUtils.normalizeMaxForwards(values.get(0));
        if (value == null) {
            throw new IOException("Max-Forwards requires one decimal value");
        }
        return value;
    }

    private static void checkIfRange(Request request) throws IOException {
        List<String> validators = request.headers(HttpHeaderNames.IF_RANGE);
        if (validators.isEmpty()) {
            return;
        }
        if (!request.containsHeader(HttpHeaderNames.RANGE)) {
            throw new IOException("If-Range requires Range");
        }

        if (validators.size() != 1) {
            throw new IOException("If-Range requires exactly one validator");
        }
        // The caller determines whether its representation has a strong date validator.
        if (!HttpHeaderUtils.isValidIfRange(validators.get(0))) {
            throw new IOException("If-Range requires a strong entity tag or IMF-fixdate HTTP-date validator");
        }
    }

    private void writeConnectionHeader(HttpHeaders headers, HttpVersion version) {
        if (this.persistentConnection) {
            if (version.isKeepAliveDefault() && !headers.containsHeader(HttpHeaderNames.CONNECTION)) {
                headers.addHeader(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
            }
            return;
        }

        // RFC 9112 Section 9.3 requires close for clients that cannot reuse the connection.
        HttpHeaderUtils.ensureConnectionClose(headers);
    }
}
