/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.internal;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.SocketAddress;
import java.net.URLDecoder;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.Supplier;
import net.hasor.cobble.CollectionUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufInputStream;
import net.hasor.neta.bytebuf.ByteBufOutputStream;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.cookie.Cookie;
import net.hasor.neta.codec.http.cookie.DefaultCookie;
import net.hasor.neta.codec.http.multipart.FileUpload;
import net.hasor.neta.codec.http.multipart.MultipartDecoder;
import net.hasor.neta.codec.http.multipart.MultipartLimits;
import net.hasor.nhttp.server.*;
import net.hasor.nhttp.server.connector.BackpressureStrategy;

/**
 * {@link ServletRequest} implementation for the streaming HTTP model.
 *
 * <p>This class holds the request line and headers separately from the body. Raw-body accessors
 * such as {@link #getBody()} and {@link #getBodyAsString()} drain the {@link InternalBodyChannel}
 * on demand and cache the aggregated bytes. Multipart accessors are different: they decode parts
 * incrementally from the body channel and do not materialize the whole request body first.</p>
 *
 * <h3>Body-drain timeout</h3>
 * <p>Each chunk read attempt uses {@code chunkReadTimeoutMillis} as the per-chunk wait.
 * Incomplete, timed-out or interrupted reads fail; partial bytes are never published as a
 * complete body. The failure is retained for subsequent body-dependent accessors.</p>
 *
 * @author 赵永春 (zyc@hasor.net)
 */
public class StreamingServletRequest implements ServletRequest {
    public static StreamingServletRequest fromFullHttpRequest(FullHttpRequest httpRequest, NetChannel channel, boolean secure, SessionManager sessionManager) {
        return fromFullHttpRequest(httpRequest, channel, secure, sessionManager, 30_000L);
    }

    public static StreamingServletRequest fromFullHttpRequest(FullHttpRequest httpRequest, NetChannel channel, boolean secure, SessionManager sessionManager, long chunkReadTimeoutMillis) {
        InternalBodyChannel bodyChannel = new InternalBodyChannel(1, BackpressureStrategy.FAST_FAIL, channel);
        ByteBuf body = httpRequest.content();
        bodyChannel.offer(new DefaultLastHttpContent(body != null ? body.copy() : ByteBuf.EMPTY));
        return new StreamingServletRequest(httpRequest, httpRequest, bodyChannel, channel, secure, sessionManager, chunkReadTimeoutMillis);
    }

    private final HttpRequest         requestLine;
    private final HttpHeaders         requestHeaders;
    private final InternalBodyChannel bodyChannel;
    private final NetChannel          channel;
    private final boolean             secure;
    private final SessionManager      sessionManager;
    private final long                chunkReadTimeoutMillis;
    private final MultipartLimits     multipartLimits;
    private final Map<String, Object> attributes = new LinkedHashMap<>();

    // Lazily parsed / computed fields
    private String                    cachedPath;
    private String                    cachedQueryString;
    private String                    targetAuthority;
    private String                    targetScheme;
    private boolean                   pathParsed                       = false;
    private Map<String, List<String>> parameterMap;
    private List<Cookie>              cookies;
    private HttpSession               session;
    private ByteBuf                   body;           // null until drained
    private boolean                   bodyDrained                      = false;
    private RuntimeException          bodyFailure;
    private List<FileUpload>          fileUploads;
    private boolean                   multipartParsed                  = false;
    private boolean                   rawBodyUnavailableAfterMultipart = false;
    private boolean                   released                         = false;

    // Async processing support
    private          Supplier<InternalAsyncContext> asyncContextSupplier; // injected by container before dispatch
    private          InternalAsyncContext           asyncContext;          // non-null after startAsync()
    private volatile boolean                        asyncStarted;
    private          DispatcherType                 dispatcherType = DispatcherType.NORMAL;
    private          String                         asyncDispatchPath;     // non-null during async dispatch

    /** Adapts an admitted server request using the limits of its running connector. */
    public StreamingServletRequest(RequestContext request, SessionManager sessionManager, ServerConfig config) {
        this(request.httpRequest, request.httpHeaders, request.bodyChannel, request.channel, request.secure, sessionManager, config.getRequestTimeoutMillis(), config.getMultipartLimits());
    }

    /**
     * @param requestLine           HTTP request line (method / URI / version)
     * @param requestHeaders        all accumulated request headers
     * @param bodyChannel           streaming body source
     * @param channel               underlying network channel
     * @param secure                {@code true} if TLS
     * @param sessionManager        session manager
     * @param chunkReadTimeoutMillis maximum wait per body chunk (ms); 0 = use 30 s default
     */
    public StreamingServletRequest(HttpRequest requestLine, HttpHeaders requestHeaders, InternalBodyChannel bodyChannel, NetChannel channel, boolean secure, SessionManager sessionManager, long chunkReadTimeoutMillis) {
        this(requestLine, requestHeaders, bodyChannel, channel, secure, sessionManager, chunkReadTimeoutMillis, MultipartLimits.DEFAULT);
    }

    /** Creates a request adapter with explicit multipart resource budgets. */
    public StreamingServletRequest(HttpRequest requestLine, HttpHeaders requestHeaders, InternalBodyChannel bodyChannel, NetChannel channel, boolean secure, SessionManager sessionManager, long chunkReadTimeoutMillis, MultipartLimits multipartLimits) {
        this.requestLine = Objects.requireNonNull(requestLine);
        this.requestHeaders = Objects.requireNonNull(requestHeaders);
        this.bodyChannel = Objects.requireNonNull(bodyChannel);
        this.channel = Objects.requireNonNull(channel);
        this.secure = secure;
        this.sessionManager = sessionManager;
        this.chunkReadTimeoutMillis = (chunkReadTimeoutMillis > 0) ? chunkReadTimeoutMillis : 30_000L;
        this.multipartLimits = Objects.requireNonNull(multipartLimits, "multipartLimits");
    }

    // =========================================================================
    // Request line
    // =========================================================================

    @Override
    public String getMethod() {
        return this.requestLine.method().name();
    }

    @Override
    public String getRequestURI() {
        return this.requestLine.uri();
    }

    @Override
    public String getRequestPath() {
        // During an async dispatch the container may override the path (e.g. AsyncContext.dispatch("/new"))
        if (this.asyncDispatchPath != null) {
            return this.asyncDispatchPath;
        }

        parsePath();
        return this.cachedPath;
    }

    @Override
    public String getQueryString() {
        parsePath();
        return this.cachedQueryString;
    }

    private void parsePath() {
        if (this.pathParsed) {
            return;
        }

        String uri = this.requestLine.uri();
        this.targetAuthority = null;
        this.targetScheme = this.requestLine.scheme();
        if (this.targetScheme != null) {
            this.targetScheme = StringUtils.lowerCase(this.targetScheme, Locale.ROOT);
        }
        boolean http2 = this.requestLine.protocolVersion().majorVersion() == 2;
        if (HttpMethod.CONNECT.equals(this.requestLine.method()) && (!http2 || !this.requestHeaders.containsHeader(HttpHeaderNames.PSEUDO_PROTOCOL))) {
            this.targetAuthority = uri;
            this.cachedPath = "";
            this.cachedQueryString = null;
            this.pathParsed = true;
            return;
        }

        int pathStart = 0;
        if (!http2 && !uri.startsWith("/") && !StringUtils.equals(uri, "*")) {
            int schemeEnd = uri.indexOf(':');
            if (schemeEnd <= 0) {
                throw new HttpBadRequestException("invalid absolute request target");
            }

            this.targetScheme = StringUtils.lowerCase(uri.substring(0, schemeEnd), Locale.ROOT);
            this.targetAuthority = "";
            pathStart = schemeEnd + 1;
            // The codec already validates syntax, including IPvFuture that java.net.URI cannot parse.
            if (uri.startsWith("//", pathStart)) {
                int authorityStart = pathStart + 2;
                pathStart = authorityStart;
                while (pathStart < uri.length() && uri.charAt(pathStart) != '/' && uri.charAt(pathStart) != '?') {
                    if (uri.charAt(pathStart) == '@') {
                        authorityStart = pathStart + 1;
                    }
                    pathStart++;
                }
                this.targetAuthority = uri.substring(authorityStart, pathStart);
            }
        }

        int idx = uri.indexOf('?', pathStart);
        if (idx >= 0) {
            this.cachedPath = uri.substring(pathStart, idx);
            this.cachedQueryString = uri.substring(idx + 1);
        } else {
            this.cachedPath = uri.substring(pathStart);
            this.cachedQueryString = null;
        }
        if (StringUtils.isEmpty(this.cachedPath) && !HttpMethod.OPTIONS.equals(this.requestLine.method()) && (StringUtils.equalsIgnoreCase("http", this.targetScheme) || StringUtils.equalsIgnoreCase("https", this.targetScheme))) {
            this.cachedPath = "/";
        }
        this.pathParsed = true;
    }

    @Override
    public String getProtocol() {
        return this.requestLine.protocolVersion().text();
    }

    @Override
    public String getScheme() {
        parsePath();
        return this.targetScheme != null ? this.targetScheme : this.secure ? "https" : "http";
    }

    @Override
    public boolean isSecure() {
        return this.secure;
    }

    // =========================================================================
    // Headers
    // =========================================================================

    @Override
    public String getHeader(String name) {
        return this.requestHeaders.getString(name);
    }

    @Override
    public List<String> getHeaders(String name) {
        return this.requestHeaders.getValues(name);
    }

    @Override
    public Iterable<String> getHeaderNames() {
        return this.requestHeaders.headerNames();
    }

    @Override
    public int getIntHeader(String name, int defaultValue) {
        return this.requestHeaders.getInt(name, defaultValue);
    }

    @Override
    public String getContentType() {
        return this.requestHeaders.getString(HttpHeaderNames.CONTENT_TYPE);
    }

    @Override
    public long getContentLength() {
        return this.requestHeaders.getLong(HttpHeaderNames.CONTENT_LENGTH, -1);
    }

    // =========================================================================
    // Parameters
    // =========================================================================

    @Override
    public String getParameter(String name) {
        List<String> values = getParameterValues(name);
        return (CollectionUtils.isNotEmpty(values)) ? values.get(0) : null;
    }

    @Override
    public List<String> getParameterValues(String name) {
        return getParameterMap().get(name);
    }

    @Override
    public Map<String, List<String>> getParameterMap() {
        checkBodyFailure();
        if (this.parameterMap == null) {
            Map<String, List<String>> parameters = new LinkedHashMap<>();
            // Query-string parameters
            String qs = getQueryString();
            if (StringUtils.isNotEmpty(qs)) {
                parseParams(qs, parameters);
            }

            // Form body (application/x-www-form-urlencoded)
            if (hasMediaType(HttpHeaderValues.APPLICATION_X_WWW_FORM_URLENCODED)) {
                ByteBuf buf = getBody();
                if (buf != null && buf.readableBytes() > 0) {
                    String formBody = buf.getString(0, buf.readableBytes(), StandardCharsets.UTF_8);
                    parseParams(formBody, parameters);
                }
            }

            // Plain text fields from multipart
            if (isMultipart()) {
                try {
                    List<FileUpload> parts = getFileUploads();
                    Charset formCharset = multipartDefaultCharset(parts);

                    for (FileUpload part : parts) {
                        if (part.filename() == null) {
                            String type = part.contentType();
                            String declared = MultipartHeaderParameters.charset(type);
                            Charset fallback = MultipartHeaderParameters.isPlainText(type) ? formCharset : StandardCharsets.UTF_8;
                            if (StringUtils.equals("_charset_", part.name())) {
                                fallback = StandardCharsets.US_ASCII;
                            }
                            Charset charset = declared == null ? fallback : multipartCharset(declared);
                            String value = part.content().getString(0, part.content().readableBytes(), charset);
                            parameters.computeIfAbsent(part.name(), k -> new ArrayList<>()).add(value);
                        }
                    }
                } catch (RuntimeException failure) {
                    throw failBody(failure);
                }
            }

            this.parameterMap = parameters;
        }
        return Collections.unmodifiableMap(this.parameterMap);
    }

    private static Charset multipartDefaultCharset(List<FileUpload> parts) {
        // The default may follow the fields that use it; inspect the complete part list first.
        for (FileUpload part : parts) {
            if (part.filename() == null && StringUtils.equals("_charset_", part.name())) {
                String declared = MultipartHeaderParameters.charset(part.contentType());
                Charset labelCharset = declared == null ? StandardCharsets.US_ASCII : multipartCharset(declared);
                return multipartCharset(part.content().getString(0, part.content().readableBytes(), labelCharset).trim());
            }
        }
        return StandardCharsets.UTF_8;
    }

    private static Charset multipartCharset(String name) {
        try {
            return Charset.forName(name);
        } catch (IllegalArgumentException invalid) {
            throw new HttpBadRequestException("Unsupported or invalid multipart charset", invalid);
        }
    }

    // =========================================================================
    // Cookies
    // =========================================================================

    @Override
    public List<Cookie> getCookies() {
        if (this.cookies == null) {
            this.cookies = new ArrayList<>();
            List<String> cookieHeaders = this.requestHeaders.getValues(HttpHeaderNames.COOKIE);
            for (String hv : cookieHeaders) {
                parseCookieHeader(hv, this.cookies);
            }
        }
        return Collections.unmodifiableList(this.cookies);
    }

    @Override
    public Cookie getCookie(String name) {
        for (Cookie c : getCookies()) {
            if (StringUtils.equals(c.name(), name)) {
                return c;
            }
        }
        return null;
    }

    // =========================================================================
    // Multipart
    // =========================================================================

    @Override
    public boolean isMultipart() {
        return hasMediaType(HttpHeaderValues.MULTIPART_FORM_DATA);
    }

    private boolean hasMediaType(String expected) {
        return hasMediaType(getContentType(), expected);
    }

    private static boolean hasMediaType(String contentType, String expected) {
        if (contentType == null) {
            return false;
        }

        // Match only type/subtype; a parameter value can contain another media type.
        int start = 0;
        int end = contentType.indexOf(';');
        if (end < 0) {
            end = contentType.length();
        }
        while (start < end && (contentType.charAt(start) == ' ' || contentType.charAt(start) == '\t')) {
            start++;
        }
        while (end > start && (contentType.charAt(end - 1) == ' ' || contentType.charAt(end - 1) == '\t')) {
            end--;
        }
        if (end - start != expected.length()) {
            return false;
        }

        for (int i = 0; i < expected.length(); i++) {
            char ch = contentType.charAt(start + i);
            if (ch >= 'A' && ch <= 'Z') {
                ch += 'a' - 'A';
            }
            if (ch != expected.charAt(i)) {
                return false;
            }
        }

        return true;
    }

    @Override
    public List<FileUpload> getFileUploads() {
        parseMultipart();
        return this.fileUploads;
    }

    @Override
    public FileUpload getFileUpload(String fieldName) {
        for (FileUpload part : getFileUploads()) {
            if (StringUtils.equals(part.name(), fieldName)) {
                return part;
            }
        }
        return null;
    }

    private void parseMultipart() {
        checkBodyFailure();
        if (this.multipartParsed) {
            return;
        }
        if (!isMultipart()) {
            this.fileUploads = Collections.emptyList();
            this.multipartParsed = true;
            return;
        }

        String boundary = MultipartDecoder.extractBoundary(getContentType());
        try {
            if (boundary == null) {
                throw new HttpBadRequestException("Missing or invalid multipart boundary");
            }

            if (this.bodyDrained) {
                ByteBuf buf = this.body;
                if (buf == null || buf.readableBytes() == 0) {
                    throw new HttpBadRequestException("Missing multipart opening boundary");
                } else {
                    this.fileUploads = StreamingMultipartDecoder.decode(new ByteBufInputStream(buf.slice(0, buf.readableBytes()), true), boundary, this.multipartLimits);
                }
            } else {
                this.fileUploads = StreamingMultipartDecoder.decode(this.bodyChannel, boundary, this.chunkReadTimeoutMillis, this.multipartLimits);
                this.bodyDrained = true;
                this.rawBodyUnavailableAfterMultipart = true;
            }
            this.multipartParsed = true;
        } catch (RuntimeException e) {
            throw failBody(e);
        }
    }

    // =========================================================================
    // Body
    // =========================================================================

    /**
     * Returns the fully-drained request body as a {@link ByteBuf}.
     *
     * <p>On the first call this blocks the worker thread, reading chunks from
     * {@link InternalBodyChannel} until the terminal content is consumed. Incomplete reads
     * throw {@link HttpProtocolException}; only a complete body is cached. Returns
     * {@code null} when a successfully completed body is empty.</p>
     */
    @Override
    public ByteBuf getBody() {
        checkBodyFailure();
        if (this.rawBodyUnavailableAfterMultipart && this.body == null) {
            throw new IllegalStateException("Raw request body is unavailable after streaming multipart parsing. Call getBody() before multipart accessors if you need the full raw body.");
        }

        drainBodyIfNeeded();
        return this.body;
    }

    @Override
    public InputStream getBodyAsStream() {
        ByteBuf buf = getBody();
        if (buf == null || buf.readableBytes() == 0) {
            return new java.io.ByteArrayInputStream(new byte[0]);
        }

        return new ByteBufInputStream(buf);
    }

    @Override
    public String getBodyAsString() {
        return getBodyAsString("UTF-8");
    }

    @Override
    public String getBodyAsString(String charset) {
        ByteBuf buf = getBody();
        if (buf == null || buf.readableBytes() == 0) {
            return "";
        }

        return buf.getString(0, buf.readableBytes(), Charset.forName(charset));
    }

    /**
     * Drains and releases the remaining request body without caching it.
     * Used when the servlet never consumed the body but the container must
     * still read through the stream before completing the request.
     */
    public void discardUnreadBody() {
        checkBodyFailure();
        if (this.bodyDrained) {
            return;
        }

        try (BodyChannelInputStream in = new BodyChannelInputStream(this.bodyChannel, this.chunkReadTimeoutMillis)) {
            in.transferTo(OutputStream.nullOutputStream());
        } catch (IOException e) {
            throw failBody(new UncheckedIOException(e));
        } catch (RuntimeException e) {
            throw failBody(e);
        }
        this.bodyDrained = true;
        this.body = null;
    }

    /**
     * Releases cached request resources and closes the underlying body channel.
     * All owned resources are attempted even if cleanup fails; the first failure is rethrown
     * with later failures suppressed. Safe to call multiple times, including after failure.
     */
    public void release() {
        if (this.released) {
            return;
        }

        this.released = true;

        Throwable failure = null;
        try {
            this.bodyChannel.close();
        } catch (RuntimeException | Error thrown) {
            failure = thrown;
        }

        List<FileUpload> uploads = this.fileUploads;
        this.fileUploads = Collections.emptyList();
        if (uploads != null) {
            for (FileUpload fileUpload : uploads) {
                if (fileUpload != null) {
                    try {
                        fileUpload.release();
                    } catch (RuntimeException | Error thrown) {
                        if (failure == null) {
                            failure = thrown;
                        } else if (failure != thrown) {
                            failure.addSuppressed(thrown);
                        }
                    }
                }
            }
        }

        ByteBuf cachedBody = this.body;
        this.body = null;
        if (cachedBody != null) {
            try {
                cachedBody.release();
            } catch (RuntimeException | Error thrown) {
                if (failure == null) {
                    failure = thrown;
                } else if (failure != thrown) {
                    failure.addSuppressed(thrown);
                }
            }
        }
        if (failure instanceof Error) {
            throw (Error) failure;
        }
        if (failure != null) {
            throw (RuntimeException) failure;
        }
    }

    /**
     * Drains all body chunks from {@link InternalBodyChannel} into {@link #body}.
     * Blocking; must be called from the worker thread.
     */
    private void drainBodyIfNeeded() {
        checkBodyFailure();
        if (this.bodyDrained) {
            return;
        }

        ByteBuf bodyBuffer = ByteBufAllocator.DEFAULT.swapFile();
        ByteBufOutputStream out = new ByteBufOutputStream(bodyBuffer);
        boolean published = false;

        try {
            try (BodyChannelInputStream in = new BodyChannelInputStream(this.bodyChannel, this.chunkReadTimeoutMillis)) {
                in.transferTo(out);
            }
            if (out.writtenBytes() > 0) {
                bodyBuffer.markWriter();
                this.body = bodyBuffer;
                published = true;
            }
            this.bodyDrained = true;
        } catch (IOException e) {
            throw failBody(new UncheckedIOException(e));
        } catch (RuntimeException e) {
            throw failBody(e);
        } finally {
            if (!published) {
                bodyBuffer.release();
            }
        }
    }

    private void checkBodyFailure() {
        if (this.bodyFailure != null) {
            throw this.bodyFailure;
        }
    }

    private RuntimeException failBody(RuntimeException failure) {
        if (this.bodyFailure == null) {
            this.bodyFailure = failure;
        }
        try {
            this.bodyChannel.close();
        } catch (RuntimeException | Error cleanup) {
            if (cleanup != this.bodyFailure) {
                this.bodyFailure.addSuppressed(cleanup);
            }
        }
        return this.bodyFailure;
    }

    // =========================================================================
    // Session
    // =========================================================================

    @Override
    public HttpSession getSession(boolean create) {
        if (this.session != null && this.session.isValid()) {
            return this.session;
        }

        Cookie sessionCookie = getCookie("NSESSIONID");
        if (sessionCookie != null) {
            this.session = this.sessionManager.getSession(sessionCookie.value());
            if (this.session != null && this.session.isValid()) {
                return this.session;
            }
        }
        if (create) {
            this.session = this.sessionManager.createSession();
        }
        return this.session;
    }

    @Override
    public HttpSession getSession() {
        return getSession(true);
    }

    // =========================================================================
    // Connection info
    // =========================================================================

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
        String authority = effectiveAuthority();
        if (StringUtils.isEmpty(authority)) {
            return null;
        }

        return authority.substring(0, hostEnd(authority));
    }

    @Override
    public int getPort() {
        String authority = effectiveAuthority();
        if (StringUtils.isNotEmpty(authority)) {
            int end = hostEnd(authority);
            if (end + 1 < authority.length()) {
                try {
                    return Integer.parseInt(authority, end + 1, authority.length(), 10);
                } catch (NumberFormatException failure) {
                    throw new HttpBadRequestException("effective request port exceeds the supported integer range", failure);
                }
            }
        }
        String scheme = getScheme();
        return StringUtils.equalsIgnoreCase("https", scheme) ? 443 : StringUtils.equalsIgnoreCase("http", scheme) ? 80 : -1;
    }

    private String effectiveAuthority() {
        parsePath();
        String authority = this.targetAuthority != null ? this.targetAuthority : this.requestHeaders.getString(HttpHeaderNames.HOST);
        if (authority == null) {
            return null;
        }

        authority = authority.trim();
        if (this.requestLine.protocolVersion().majorVersion() == 2) {
            // HTTP/2 maps the complete authority, including non-HTTP userinfo, into Host.
            int userEnd = authority.indexOf('@');
            if (userEnd >= 0) {
                authority = authority.substring(userEnd + 1);
            }
        }
        return authority;
    }

    private static int hostEnd(String authority) {
        if (authority.charAt(0) == '[') {
            int end = authority.indexOf(']');
            if (end < 0) {
                throw new HttpBadRequestException("unterminated authority IP literal");
            }

            return end + 1;
        }

        int end = authority.indexOf(':');
        return end < 0 ? authority.length() : end;
    }

    // =========================================================================
    // Attributes
    // =========================================================================

    @Override
    public Object getAttribute(String name) {
        return this.attributes.get(name);
    }

    @Override
    public void setAttribute(String name, Object value) {
        this.attributes.put(name, value);
    }

    @Override
    public void removeAttribute(String name) {
        this.attributes.remove(name);
    }

    // =========================================================================
    // Async processing
    // =========================================================================

    /**
     * Injects the factory that creates the {@link InternalAsyncContext} for this request.
     * Must be called by the container (i.e. {@code NetaHttpServer.handleRequest}) before
     * the request is dispatched to the servlet.
     */
    public void setAsyncContextSupplier(Supplier<InternalAsyncContext> supplier) {
        this.asyncContextSupplier = supplier;
    }

    /**
     * Enters a redispatch while retaining the request's single async lifecycle owner.
     */
    public void resetAsyncState() {
        this.asyncContext.enterDispatch();
        this.asyncStarted = false;
    }

    /** Ends the container callback before arming its async timeout or delivering completion. */
    public void onContainerReturn() {
        if (this.asyncContext != null) {
            this.asyncContext.onContainerReturn();
        }
    }

    /**
     * Sets the dispatcher type for async re-dispatches.
     * Called by the container when submitting an async dispatch.
     */
    public void setDispatcherType(DispatcherType type) {
        this.dispatcherType = type;
    }

    /**
     * Overrides the path returned by {@link #getRequestPath()} during an async dispatch.
     * When {@code null} the original request URI path is used.
     */
    public void setAsyncDispatchPath(String path) {
        this.asyncDispatchPath = path;
        this.pathParsed = false; // force re-parse on next getRequestPath() call
    }

    @Override
    public AsyncContext startAsync() {
        if (this.asyncContextSupplier == null) {
            throw new UnsupportedOperationException("Async processing is not supported in this context.");
        }
        if (this.asyncStarted) {
            throw new IllegalStateException("Async processing was already started during this dispatch");
        }

        if (this.asyncContext == null) {
            this.asyncContext = this.asyncContextSupplier.get();
            this.asyncStarted = true;
        } else {
            this.asyncStarted = true;
            try {
                this.asyncContext.fireOnStartAsync();
            } catch (RuntimeException | Error failure) {
                this.asyncStarted = false;
                throw failure;
            }
        }
        return this.asyncContext;
    }

    @Override
    public boolean isAsyncStarted() {
        return this.asyncStarted && this.asyncContext.isAsyncStarted();
    }

    @Override
    public AsyncContext getAsyncContext() {
        if (this.asyncContext == null) {
            throw new IllegalStateException("startAsync() has not been called on this request.");
        }
        return this.asyncContext;
    }

    @Override
    public DispatcherType getDispatcherType() {
        return this.dispatcherType;
    }

    // =========================================================================
    // Accessors for container internals
    // =========================================================================

    /** Returns the current session if one has been resolved, or {@code null}. */
    public HttpSession getResolvedSession() {
        return this.session;
    }

    /** Returns the underlying network channel. */
    public NetChannel getChannel() {
        return this.channel;
    }

    // =========================================================================
    // Static helpers
    // =========================================================================

    private static void parseParams(String query, Map<String, List<String>> out) {
        for (String pair : query.split("&")) {
            if (StringUtils.isEmpty(pair)) {
                continue;
            }

            int eq = pair.indexOf('=');
            String key, value;
            if (eq >= 0) {
                key = URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8);
                value = URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
            } else {
                key = URLDecoder.decode(pair, StandardCharsets.UTF_8);
                value = "";
            }
            out.computeIfAbsent(key, k -> new ArrayList<>()).add(value);
        }
    }

    private static void parseCookieHeader(String headerValue, List<Cookie> out) {
        if (StringUtils.isEmpty(headerValue)) {
            return;
        }
        for (String part : headerValue.split(";")) {
            String trimmed = part.trim();
            int eq = trimmed.indexOf('=');
            if (eq > 0) {
                out.add(new DefaultCookie(trimmed.substring(0, eq).trim(), trimmed.substring(eq + 1).trim()));
            }
        }
    }
}
