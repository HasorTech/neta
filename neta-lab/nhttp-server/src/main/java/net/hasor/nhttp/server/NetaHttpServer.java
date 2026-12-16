/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpSoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2Context;
import net.hasor.neta.codec.http.h2.Http2ErrorCode;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import net.hasor.neta.codec.http.multipart.MultipartLimits;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeAuthorizer;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeEvent;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.connector.*;
import net.hasor.nhttp.server.container.ConnectionManager;
import net.hasor.nhttp.server.container.DefaultErrorHandler;
import net.hasor.nhttp.server.container.ServerEventBus;
import net.hasor.nhttp.server.container.ServletDispatcher;
import net.hasor.nhttp.server.cors.CorsConfig;
import net.hasor.nhttp.server.cors.CorsUtil;
import net.hasor.nhttp.server.internal.*;

/**
 * Main HTTP server built on the Neta AIO framework.
 *
 * <h3>Architecture overview</h3>
 * <pre>
 * IO thread (neta pipeline)
 *   ├─ ConnectionLifecycleHandler  ← fires onConnectionOpen / onConnectionClose
 *   ├─ Protocol routing (H1 / H2 / H2C)
 *   ├─ HttpRequestHandler          ← accumulates headers, fires onHttpRequest callback
 *   └─ WebSocketLifecycleHandler   ← fires onWebSocketOpen callback
 *
 * Worker thread (RequestManager executor)
 *   └─ handleRequest()
 *        ├─ StreamingServletRequest  ← adapts codec objects to ServletRequest
 *        ├─ InternalServletResponse  ← writes through ResponseSink (H1 / H2)
 *        └─ ServletDispatcher.dispatch() → servlet / filter chain
 * </pre>
 *
 * <h3>Protocols</h3>
 * <ul>
 *   <li>{@link #start} — plain HTTP/1.1 + h2c (HTTP/2 cleartext)</li>
 *   <li>{@link #startSSL} — HTTPS with ALPN (h2 / http/1.1)</li>
 *   <li>{@link #startHttp3} — HTTP/3 over QUIC (UDP)</li>
 * </ul>
 *
 * @author 赵永春 (zyc@hasor.net)
 */
public class NetaHttpServer {
    private static final Logger logger = Logger.getLogger(NetaHttpServer.class);

    // =========================================================================
    // Server configuration
    // =========================================================================

    private final ServerConfig.Builder configuration = ServerConfig.builder();

    // ALPN negotiation, CORS dispatch and the response name also use these settings directly.
    private String      serverName   = "Neta-HTTP";
    private boolean     http2Enabled = true;
    private SslConfig   sslConfig;
    private CorsConfig  corsConfig;
    private TcpSoConfig tcpConfig;

    // =========================================================================
    // Always-present infrastructure
    // =========================================================================

    private final NetManager            netManager;
    private final DefaultSessionManager sessionManager = new DefaultSessionManager();
    private final ServletDispatcher     dispatcher     = new ServletDispatcher();
    private final ServerEventBus        eventBus       = new ServerEventBus();

    // =========================================================================
    // Initialised at start() time
    // =========================================================================

    private ServerConfig      builtConfig;
    private RequestManager    requestManager;
    private ConnectionManager connectionManager;
    private ErrorHandler      activeErrorHandler;

    /** Active async contexts; scanned every second by the timeout watchdog. */
    private final Set<InternalAsyncContext>    asyncContexts     = ConcurrentHashMap.newKeySet();
    private final Set<DefaultWebSocketSession> webSocketSessions = ConcurrentHashMap.newKeySet();
    /** Single-thread daemon that fires AsyncListener#onTimeout when requests exceed their deadline. */
    private       ScheduledExecutorService     asyncWatchdog;

    // =========================================================================
    // Connectors
    // =========================================================================

    private Connector connector;
    private int       http3Port = -1;

    // =========================================================================
    // Server state
    // =========================================================================

    private volatile boolean        running   = false;
    private final    CountDownLatch stopLatch = new CountDownLatch(1);

    /** Creates a server with the default network configuration. */
    public NetaHttpServer() {
        this(new NetConfig());
    }

    /** Creates a server with its own network manager using the supplied network configuration. */
    public NetaHttpServer(NetConfig netConfig) {
        this.netManager = new NetManager(Objects.requireNonNull(netConfig, "netConfig"));
    }

    // =========================================================================
    // Configuration setters (fluent)
    // =========================================================================

    /** Sets the value for the {@code Server} response header. */
    public NetaHttpServer serverName(String serverName) {
        this.serverName = serverName;
        return this;
    }

    /** Sets the transport and socket options used by the HTTP and HTTPS listeners. */
    public NetaHttpServer tcpConfig(TcpSoConfig tcpConfig) {
        this.ensureNotRunning();
        this.tcpConfig = Objects.requireNonNull(tcpConfig, "tcpConfig");
        return this;
    }

    /** Sets the context path prefix (default: empty string). */
    public NetaHttpServer contextPath(String contextPath) {
        this.configuration.contextPath(contextPath);
        return this;
    }

    /** Sets the maximum request body size in bytes. Use {@code 0} or a negative value for no transport-level limit. */
    public NetaHttpServer maxContentLength(int bytes) {
        this.configuration.maxContentLength(bytes);
        return this;
    }

    /** Maximum complete WebSocket message size; defaults to 1 MiB. */
    public NetaHttpServer maxWebSocketMessageLength(int bytes) {
        ensureNotRunning();
        this.configuration.maxWebSocketMessageLength(bytes);
        return this;
    }

    /** Close acknowledgment deadline; the watchdog checks it once per second. */
    public NetaHttpServer webSocketCloseTimeout(long millis) {
        ensureNotRunning();
        this.configuration.webSocketCloseTimeout(millis);
        return this;
    }

    /** Sets the maximum request-line length. */
    public NetaHttpServer maxInitialLineLength(int len) {
        this.configuration.maxInitialLineLength(len);
        return this;
    }

    /**
     * Sets the maximum header section size in bytes. For HTTP/2 this is the
     * uncompressed sum of field-name and field-value octets plus 32 bytes per field,
     * including pseudo-fields; it applies independently to headers and trailers.
     */
    public NetaHttpServer maxHeaderSize(int size) {
        this.configuration.maxHeaderSize(size);
        return this;
    }

    /** Sets the maximum HTTP content chunk size. */
    public NetaHttpServer maxChunkSize(int size) {
        this.configuration.maxChunkSize(size);
        return this;
    }

    /** Sets multipart metadata budgets; defaults to 8 KiB per part's headers and 128 parts. */
    public NetaHttpServer multipartLimits(MultipartLimits limits) {
        this.configuration.multipartLimits(limits);
        return this;
    }

    /** Sets the per-request streaming body queue capacity. */
    public NetaHttpServer bodyQueueCapacity(int capacity) {
        this.configuration.bodyQueueCapacity(capacity);
        return this;
    }

    /** Sets the server's concurrent request limit. A nonpositive value disables the limit. */
    public NetaHttpServer maxConcurrentRequests(int max) {
        this.ensureNotRunning();
        this.configuration.maxConcurrentRequests(max);
        return this;
    }

    /**
     * Sets the per-response local body buffer limit (default 1 MiB).
     * Oversized writes throw IOException without implicitly committing response headers.
     * This is not a limit on the total size of an explicitly streamed response.
     */
    public NetaHttpServer responseBufferLimit(int bytes) {
        ensureNotRunning();
        this.configuration.responseBufferLimit(bytes);
        return this;
    }

    /** Configures finite pending-body budgets and bounded response-output waits. */
    public NetaHttpServer responseOutputLimits(ResponseOutputLimits limits) {
        ensureNotRunning();
        this.configuration.responseOutputLimits(limits);
        return this;
    }

    /** Sets the backpressure strategy used when the request body queue is full. */
    public NetaHttpServer backpressureStrategy(BackpressureStrategy strategy) {
        this.configuration.backpressureStrategy(Objects.requireNonNull(strategy, "strategy"));
        return this;
    }

    /** Sets the session timeout in seconds. */
    public NetaHttpServer sessionTimeout(int seconds) {
        this.sessionManager.setDefaultMaxInactiveInterval(seconds);
        return this;
    }

    /** Sets the idle HTTP connection timeout in milliseconds (default 60s; non-positive disables it). */
    public NetaHttpServer connectionIdleTimeout(long millis) {
        ensureNotRunning();
        this.configuration.connectionIdleTimeout(millis);
        return this;
    }

    /** Enables or disables HTTP/2 support (default: enabled). */
    public NetaHttpServer http2(boolean enabled) {
        this.http2Enabled = enabled;
        return this;
    }

    /** Configures SSL/TLS for HTTPS support. */
    public NetaHttpServer ssl(SslConfig sslConfig) {
        this.sslConfig = sslConfig;
        return this;
    }

    /** Configures CORS. */
    public NetaHttpServer cors(CorsConfig corsConfig) {
        this.corsConfig = corsConfig;
        return this;
    }

    /** Sets a custom error handler (default: {@link DefaultErrorHandler}). */
    public NetaHttpServer errorHandler(ErrorHandler handler) {
        this.configuration.errorHandler(handler);
        return this;
    }

    /** Sets a custom worker {@link ExecutorService} (default: internal cached-thread-pool). */
    public NetaHttpServer executor(ExecutorService executor) {
        this.configuration.executor(executor);
        return this;
    }

    /** Adds a lifecycle listener. */
    public NetaHttpServer addListener(ServerListener listener) {
        this.eventBus.addListener(listener);
        return this;
    }

    // =========================================================================
    // Servlet / Filter / WebSocket registration
    // =========================================================================

    /** Registers a servlet at the given URL pattern. */
    public NetaHttpServer addServlet(String urlPattern, HttpServlet servlet) {
        this.dispatcher.addServlet(urlPattern, servlet);
        return this;
    }

    /** Registers a filter at the given URL pattern. */
    public NetaHttpServer addFilter(String urlPattern, Filter filter) {
        this.dispatcher.addFilter(urlPattern, filter);
        return this;
    }

    /** Registers a WebSocket handler at the given exact path. */
    public NetaHttpServer addWebSocket(String path, WebSocketHandler handler) {
        this.dispatcher.addWebSocket(path, handler);
        return this;
    }

    /** Sets the default servlet for unmatched paths. */
    public NetaHttpServer setDefaultServlet(HttpServlet defaultServlet) {
        this.dispatcher.setDefaultServlet(defaultServlet);
        return this;
    }

    // =========================================================================
    // Lifecycle
    // =========================================================================

    /** Starts a plain-HTTP listener on the given port (HTTP/1.1 + h2c). */
    public NetaHttpServer start(int port) throws Exception {
        return start(new InetSocketAddress(port));
    }

    /** Starts a plain-HTTP listener on the given address (HTTP/1.1 + h2c). */
    public NetaHttpServer start(InetSocketAddress address) throws Exception {
        ensureNotRunning();
        initComponents();

        this.bindConnector(new HttpConnector(createWsAuthorizer(), this.tcpConfig), address);

        String protocols = this.http2Enabled ? "http/1.1, h2c" : "http/1.1";
        logger.info("Neta HTTP server started on " + this.getLocalAddress() + " (protocols: " + protocols + ")");
        this.eventBus.fireServerStarted(this);
        return this;
    }

    /** Starts an HTTPS listener on the given port with ALPN protocol negotiation. */
    public NetaHttpServer startSSL(int port) throws Exception {
        return startSSL(new InetSocketAddress(port));
    }

    /** Starts an HTTPS listener on the given address with ALPN protocol negotiation. */
    public NetaHttpServer startSSL(InetSocketAddress address) throws Exception {
        if (this.sslConfig == null) {
            throw new IllegalStateException("SSL configuration is required. Call ssl() first.");
        }

        ensureNotRunning();
        initComponents();

        this.bindConnector(new HttpsConnector(createWsAuthorizer(), this.tcpConfig), address);

        String protocols = this.http2Enabled ? "h2, http/1.1" : "http/1.1";
        logger.info("Neta HTTPS server started on " + this.getLocalAddress() + " (protocols: " + protocols + ")");
        this.eventBus.fireServerStarted(this);
        return this;
    }

    /** Starts an HTTP/3 over QUIC (UDP) listener on the given port. */
    public NetaHttpServer startHttp3(int port) throws Exception {
        return startHttp3(new InetSocketAddress(port));
    }

    /** Starts an HTTP/3 listener with the server certificate and h3 ALPN configured through {@link #ssl}. */
    public NetaHttpServer startHttp3(InetSocketAddress address) throws Exception {
        if (this.sslConfig == null || !Arrays.equals(new String[] { "h3" }, this.sslConfig.getAppProtocol())) {
            throw new IllegalStateException("HTTP/3 requires SSL configuration with h3 as the only ALPN protocol. Call ssl() first.");
        }

        ensureNotRunning();
        initComponents();

        this.bindConnector(new Http3Connector(), address);
        this.http3Port = this.getLocalAddress().getPort();

        logger.info("Neta HTTP/3 (QUIC) server started on UDP " + this.getLocalAddress());
        this.eventBus.fireServerStarted(this);
        return this;
    }

    private void bindConnector(Connector connector, InetSocketAddress address) throws Exception {
        connector.start(this.netManager, address, this.builtConfig, new DispatchCallbackImpl());
        this.connector = connector;
        this.running = true;
    }

    /** Stops the server and releases all resources. */
    public void stop() {
        if (!this.running) {
            return;
        }

        this.eventBus.fireServerStopping(this);
        this.running = false;
        this.stopLatch.countDown();

        long timeoutMillis = this.builtConfig.getGracefulShutdownMillis();
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(0L, timeoutMillis));
        stopConnector(this.connector);
        if (this.connector instanceof Http3Connector) {
            this.stopWatchdog();
            this.requestManager.shutdown(timeoutMillis);
            this.connectionManager.closeAll();
        } else {
            this.drainHttpConnections(deadlineNanos);
        }

        // Destroy servlets and filters
        this.dispatcher.destroy();

        try {
            this.netManager.shutdown();
        } catch (Exception e) {
            logger.warn("Error shutting down NetManager", e);
        }

        this.eventBus.fireServerStopped(this);
        this.webSocketSessions.clear();
        logger.info("Neta HTTP server stopped");
    }

    private void drainHttpConnections(long deadlineNanos) {
        // Seal registration before starting protocol drains, including accepts already in progress.
        List<NetChannel> channels = this.connectionManager.stopAccepting();
        Set<NetChannel> http2 = new HashSet<>();
        for (NetChannel channel : channels) {
            if (channel.findProtoContext(Http2Context.class) != null) {
                http2.add(channel);
            }
        }
        this.requestManager.stopAcceptingExcept(http2);

        List<Future<?>> pending = new ArrayList<>(channels.size());
        for (NetChannel channel : http2) {
            pending.add(new Http2ServerDrain(channel, deadlineNanos).begin());
        }
        awaitShutdown(pending, deadlineNanos);
        this.requestManager.shutdownBefore(deadlineNanos);
        this.stopWatchdog();

        // Protocol completion and physical write completion have separate owners.
        pending.clear();
        SoContextService context = (SoContextService) this.netManager.getContext();
        for (NetChannel channel : channels) {
            CompletableFuture<Void> closed = new CompletableFuture<>();
            context.submitSoTask(new SimpleTask(() -> channel.close().onFinal(done -> closed.complete(null))), null).onFailed(task -> closed.completeExceptionally(task.getCause())).onCancel(task -> closed.cancel(false));
            pending.add(closed);
        }
        awaitShutdown(pending, deadlineNanos);
    }

    private void stopWatchdog() {
        if (this.asyncWatchdog != null) {
            this.asyncWatchdog.shutdownNow();
        }
    }

    private static void awaitShutdown(List<Future<?>> pending, long deadlineNanos) {
        for (Future<?> operation : pending) {
            long remaining = deadlineNanos - System.nanoTime();
            if (remaining <= 0) {
                return;
            }
            try {
                operation.get(remaining, TimeUnit.NANOSECONDS);
            } catch (ExecutionException | CancellationException finished) {
                // A failed or closed connection cannot participate in the remaining drain.
            } catch (TimeoutException timeout) {
                return;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /** Blocks the calling thread until the server is stopped. */
    public void await() throws InterruptedException {
        this.stopLatch.await();
    }

    /** Returns {@code true} if the server is currently running. */
    public boolean isRunning() {
        return this.running;
    }

    /** Returns the address of the active listener, including an assigned ephemeral port. */
    public InetSocketAddress getLocalAddress() {
        return this.running ? this.connector.getLocalAddress() : null;
    }

    // =========================================================================
    // Accessors
    // =========================================================================

    /** Returns the session manager. */
    public SessionManager getSessionManager() {
        return this.sessionManager;
    }

    /** Returns the underlying {@link NetManager}. */
    public NetManager getNetManager() {
        return this.netManager;
    }

    /** Returns the event bus; use to add {@link ServerListener}s after construction. */
    public ServerEventBus getEventBus() {
        return this.eventBus;
    }

    // =========================================================================
    // Initialization helpers
    // =========================================================================

    private void ensureNotRunning() {
        if (this.running) {
            throw new IllegalStateException("Server is already running");
        }
    }

    /**
     * Initialises all components that cannot be created before configuration is finalised.
     * Idempotent: safe to call from multiple {@code startXxx} methods.
     */
    private void initComponents() throws Exception {
        if (this.builtConfig != null) {
            return; // already initialised
        }

        this.builtConfig = this.configuration.serverName(this.serverName).http2(this.http2Enabled).ssl(this.sslConfig).cors(this.corsConfig).build();

        this.connectionManager = new ConnectionManager(this.builtConfig.getMaxConnections(), this.builtConfig.getConnectionIdleTimeoutMillis());
        ErrorHandler handler = this.builtConfig.getErrorHandler();
        this.activeErrorHandler = handler != null ? handler : new DefaultErrorHandler();

        DefaultServletContext servletContext = new DefaultServletContext(this.serverName, this.builtConfig.getContextPath(), this.corsConfig, this.sessionManager);
        this.dispatcher.init(servletContext);

        this.requestManager = new RequestManager(this.builtConfig, this::handleRequest);

        // Async timeout watchdog — fires once per second, checks all live async contexts.
        this.asyncWatchdog = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "neta-async-watchdog");
            t.setDaemon(true);
            return t;
        });
        this.asyncWatchdog.scheduleAtFixedRate(this::checkAsyncTimeouts, 1, 1, TimeUnit.SECONDS);
    }

    /**
     * Invoked by {@link #asyncWatchdog} once per second.
     * Purges completed contexts and schedules expired notifications under request ownership.
     * Async timeout listeners never run directly on this scanning thread.
     * Finally checks idle HTTP connections, independently of an async listener failure.
     */
    private void checkAsyncTimeouts() {
        try {
            // Remove completed entries first to keep the set small
            this.asyncContexts.removeIf(InternalAsyncContext::isCompleted);
            this.requestManager.checkAsyncTimeouts();
        } catch (Throwable t) {
            logger.warn("Error in async timeout watchdog", t);
        } finally {
            try {
                for (DefaultWebSocketSession session : this.webSocketSessions) {
                    try {
                        if (session.checkCloseTimeout(this.builtConfig.getWebSocketCloseTimeoutMillis())) {
                            this.webSocketSessions.remove(session);
                        }
                    } catch (Throwable failure) {
                        logger.warn("Error checking WebSocket close timeout", failure);
                    }
                }
            } finally {
                this.connectionManager.evictIdle();
            }
        }
    }

    private WebSocketHandshakeAuthorizer createWsAuthorizer() {
        return (scope, event, callback) -> {
            WebSocketHandler wsHandler = this.dispatcher.findWebSocketHandler(webSocketRoutePath(event.requestPath()));
            if (wsHandler == null) {
                byte[] body = ("No WebSocket handler for: " + event.requestPath()).getBytes(StandardCharsets.UTF_8);
                callback.reject(HttpStatus.NOT_FOUND, body);
            } else {
                callback.accept();
            }
        };
    }

    private static void stopConnector(Connector connector) {
        if (connector != null) {
            try {
                connector.stop();
            } catch (Throwable e) {
                logger.warn("Error stopping connector " + connector.getProtocol(), e);
            }
        }
    }

    private static String webSocketRoutePath(String target) {
        if (target == null) {
            return null;
        }

        int pathStart = 0;
        if (!target.startsWith("/")) {
            int schemeEnd = target.indexOf(':');
            if (schemeEnd > 0) {
                pathStart = schemeEnd + 1;
                if (target.startsWith("//", pathStart)) {
                    pathStart += 2;
                    while (pathStart < target.length() && target.charAt(pathStart) != '/' && target.charAt(pathStart) != '?')
                        pathStart++;
                }
            }
        }

        int query = target.indexOf('?', pathStart);
        String path = target.substring(pathStart, query < 0 ? target.length() : query);
        return StringUtils.isEmpty(path) ? "/" : path;
    }

    // =========================================================================
    // Request handler (worker thread)
    // =========================================================================

    /**
     * Processes one HTTP request on a worker thread.
     * Called by {@link RequestManager} after the IO thread hands off the request.
     *
     * <h3>Async processing</h3>
     * <p>If the servlet calls {@link ServletRequest#startAsync()}, {@link #handleRequest} returns
     * without committing the response.  {@link RequestManager} detects {@code ctx.asyncStarted}
     * and skips the concurrency-slot release.  The {@link InternalAsyncContext#complete()} call
     * (on any thread) triggers the final commit and releases the slot.</p>
     */
    private void handleRequest(RequestContext ctx) {
        StreamingServletRequest req = new StreamingServletRequest(ctx, this.sessionManager, this.builtConfig);
        CorsConfig requestCors = this.corsConfig;
        boolean corsEnabled = requestCors != null && requestCors.isEnabled();
        boolean corsPreflight = corsEnabled && CorsUtil.isPreflightRequest(ctx.httpRequest, ctx.httpHeaders);
        Consumer<HttpHeaders> responseHeaderPolicy = null;
        if (corsEnabled && !corsPreflight) {
            String origin = CorsUtil.getOrigin(ctx.httpHeaders);
            responseHeaderPolicy = headers -> CorsUtil.applySimpleCorsHeadersForOrigin(origin, headers, requestCors);
        }
        InternalServletResponse resp = new InternalServletResponse(ctx.responseSink, this.serverName, this.builtConfig.getResponseBufferLimit(), this.builtConfig.getResponseOutputLimits(), responseHeaderPolicy);

        configureAsyncRequest(ctx, req, resp);

        try {
            this.connectionManager.onRequestStarted(ctx.channel);
            this.eventBus.fireRequestReceived(req);
            HttpProtocolException rejected = ctx.bodyChannel.failure();
            if (rejected != null) {
                throw rejected;
            }

            // CORS preflight (fast-path: no servlet involvement)
            if (corsPreflight) {
                handleCORSPreflight(ctx, resp, requestCors);
                return; // finally block handles cleanup
            }

            this.dispatcher.dispatch(req, resp);

            // If async was started by the servlet, hand control to AsyncContext.complete()
            if (ctx.asyncStarted) {
                return; // RequestManager's finally will see asyncStarted=true and skip slot release
            }

            // If the servlet never consumed the body, drain and discard it before
            // completing the request so large uploads don't get abandoned mid-stream.
            req.discardUnreadBody();

            // Wire session cookie now that the servlet has (possibly) created one
            HttpSession resolvedSession = req.getResolvedSession();
            if (resolvedSession != null) {
                resp.setSession(resolvedSession);
            }

            // Advertise HTTP/3 via Alt-Svc
            if (!resp.isCommitted() && this.http3Port > 0) {
                resp.addHeader("Alt-Svc", "h3=\":" + this.http3Port + "\"; ma=86400");
            }

            resp.commit();
        } catch (Throwable t) {
            if (ctx.asyncStarted) {
                handleAsyncFailure((InternalAsyncContext) req.getAsyncContext(), t);
            } else {
                logger.warn("Error processing request: " + ctx.httpRequest.uri(), t);
                handleRequestFailure(ctx, req, resp, t);
            }
        } finally {
            // Skip the synchronous cleanup when async is active — asyncCleanup owns it
            if (!ctx.asyncStarted) {
                try {
                    try {
                        long elapsed = System.currentTimeMillis() - ctx.receivedTimeMillis;
                        this.eventBus.fireRequestCompleted(req, resp, elapsed);
                    } finally {
                        try {
                            resp.release();
                            req.release();
                        } finally {
                            this.connectionManager.onRequestCompleted(ctx.channel);
                        }
                    }
                } finally {
                    releaseRequestMetadata(ctx);
                }
            } else {
                req.onContainerReturn();
            }
        }
    }

    private void configureAsyncRequest(RequestContext ctx, StreamingServletRequest req, InternalServletResponse resp) {
        // Completion and failure can race to release the same request slot.
        final AtomicBoolean cleanupDone = new AtomicBoolean(false);
        final Runnable asyncCleanup = () -> {
            if (!cleanupDone.compareAndSet(false, true)) {
                return;
            }

            // Terminal ownership must not depend on the watchdog making another scan.
            this.asyncContexts.remove(req.getAsyncContext());
            try {
                this.connectionManager.onRequestCompleted(ctx.channel);
                long elapsed = System.currentTimeMillis() - ctx.receivedTimeMillis;
                this.eventBus.fireRequestCompleted(req, resp, elapsed);
                req.release();
            } finally {
                try {
                    releaseRequestMetadata(ctx);
                } finally {
                    this.requestManager.releaseSlot(ctx);
                }
            }
        };

        req.setAsyncContextSupplier(() -> {
            InternalAsyncContext asyncCtx = new InternalAsyncContext(req, resp, this.builtConfig.getRequestTimeoutMillis(), asyncCleanup, path -> dispatchAsync(ctx, req, resp, path), cause -> handleRequestFailure(ctx, req, resp, cause));
            // Terminal cleanup removes this registration, including when resource release fails.
            this.asyncContexts.add(asyncCtx);
            this.requestManager.startAsync(ctx, asyncCtx);
            return asyncCtx;
        });
    }

    private void dispatchAsync(RequestContext ctx, StreamingServletRequest req, InternalServletResponse resp, String path) {
        InternalAsyncContext owner = (InternalAsyncContext) req.getAsyncContext();
        try {
            this.requestManager.executeAsync(ctx, () -> {
                try {
                    req.resetAsyncState();
                    req.setDispatcherType(DispatcherType.ASYNC);
                    req.setAsyncDispatchPath(path);
                    resp.setHeadRepresentationRendered(false);
                    this.dispatcher.dispatch(req, resp);
                    // A servlet can start a new async cycle during redispatch.
                    if (!req.isAsyncStarted()) {
                        owner.complete();
                    } else {
                        ctx.asyncStarted = true;
                    }
                } catch (Throwable t) {
                    handleAsyncFailure(owner, t);
                } finally {
                    req.onContainerReturn();
                }
            }, failure -> handleAsyncFailure(owner, failure));
        } catch (Throwable t) {
            handleAsyncFailure(owner, t);
        }
    }

    private static void releaseRequestMetadata(RequestContext ctx) {
        // Full requests are released by the body channel; staged metadata belongs to this handler.
        if (!(ctx.httpRequest instanceof FullHttpRequest)) {
            try {
                ctx.httpRequest.release();
            } finally {
                if (ctx.httpHeaders != ctx.httpRequest) {
                    ctx.httpHeaders.release();
                }
            }
        }
    }

    private void handleAsyncFailure(InternalAsyncContext owner, Throwable cause) {
        if (owner.isCompleted()) {
            return;
        }

        logger.warn("Error during async request", cause);
        owner.handleError(cause);
    }

    private void handleRequestFailure(RequestContext ctx, StreamingServletRequest req, InternalServletResponse resp, Throwable cause) {
        if (ctx.channel.isClose() || ctx.bodyChannel.failure() != null) {
            return;
        }
        if (resp.isCommitted()) {
            abortFailedResponse(ctx, cause);
            return;
        }

        HttpStatus status = cause instanceof HttpProtocolException ? ((HttpProtocolException) cause).status() : HttpStatus.INTERNAL_SERVER_ERROR;
        boolean http1 = ctx.httpRequest.protocolVersion().majorVersion() < 2;

        try {
            resp.reset();
            if (http1) {
                resp.setHeader(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
            }
            this.activeErrorHandler.handleError(status.code(), status.reasonPhrase(), cause, req, resp);
            resp.commit();
        } catch (Throwable failure) {
            logger.warn("Error handler failed", failure);
            abortFailedResponse(ctx, failure);
        } finally {
            // An error can leave unread request bytes, so HTTP/1 cannot promise persistence.
            if (http1) {
                ctx.channel.close();
            }
        }
    }

    private void abortFailedResponse(RequestContext ctx, Throwable cause) {
        if (ctx.httpRequest.protocolVersion().majorVersion() != 2) {
            ctx.channel.close();
            return;
        }
        try {
            long code = cause instanceof HttpProtocolException ? Http2ErrorCode.CANCEL : Http2ErrorCode.INTERNAL_ERROR;
            ctx.protoContext.fireEventSnd(Http2ResetEvent.class, new Http2ResetEvent(ctx.httpRequest.streamId(), code));
        } catch (Throwable failure) {
            logger.warn("Failed to abort HTTP/2 response", failure);
            ctx.channel.closeNow();
        }
    }

    /**
     * Sends a CORS preflight response (204 No Content) without invoking any servlet.
     */
    private void handleCORSPreflight(RequestContext ctx, InternalServletResponse resp, CorsConfig requestCors) throws IOException {
        resp.setStatus(204);
        CorsUtil.applyPreflightCorsHeaders(ctx.httpRequest, ctx.httpHeaders, resp.getResponseHeaders(), requestCors);
        resp.setHeader(HttpHeaderNames.CONTENT_LENGTH, HttpHeaderValues.ZERO);
        resp.commit();
    }

    // =========================================================================
    // RequestDispatchCallback (IO-thread bridge)
    // =========================================================================

    /**
     * Bridges the connector (IO-thread) layer to the container (worker-thread) layer.
     */
    private class DispatchCallbackImpl implements RequestDispatchCallback {

        @Override
        public void onHttpCancelled(NetChannel channel, ResponseSink responseSink) {
            requestManager.cancelResponse(channel, responseSink);
        }

        @Override
        public void onHttpContinue(NetChannel channel, HttpVersion version, BodyChannel body, Runnable response) {
            requestManager.continueResponse(channel, version, body, response);
        }

        @Override
        public void onHttpRejected(NetChannel channel, HttpVersion version, BodyChannel body, Runnable response) {
            requestManager.rejectResponse(channel, version, body, response);
        }

        @Override
        public void onHttpRequest(ProtoContext context, HttpRequest requestLine, HttpHeaders requestHeaders, BodyChannel bodyChannel, ResponseSink responseSink, NetChannel channel, boolean secure) {
            RequestContext requestCtx = new RequestContext(requestLine, requestHeaders, (InternalBodyChannel) bodyChannel, responseSink, channel, context, secure);

            boolean dispatched = requestManager.tryDispatch(requestCtx);
            if (!dispatched) {
                requestManager.reject(requestCtx, () -> sendIoError(context, responseSink, 503, "Service Unavailable"));
            }
        }

        @Override
        public void onWebSocketOpen(ProtoContext context, WebSocketHandshakeEvent event, NetChannel channel, boolean secure) {
            WebSocketHandler wsHandler = dispatcher.findWebSocketHandler(webSocketRoutePath(event.requestPath()));
            if (wsHandler == null) {
                return; // authorizer already rejected unknown paths; guard anyway
            }

            HandshakeRequest upgradeReq = new HandshakeRequest(event, channel, secure, sessionManager);
            DefaultWebSocketSession wsSession = new DefaultWebSocketSession(context, channel, event, upgradeReq) {
                @Override
                public void markClosed() {
                    try {
                        super.markClosed();
                    } finally {
                        // Terminal ownership must not depend on another watchdog scan.
                        webSocketSessions.remove(this);
                    }
                }
            };

            // The application context owns one upgraded connection or one HTTP/2 stream.
            context.context(WebSocketHandler.class, wsHandler);
            context.context(WebSocketSession.class, wsSession);
            webSocketSessions.add(wsSession);

            try {
                wsHandler.onOpen(wsSession);
            } catch (Throwable e) {
                logger.warn("WebSocketHandler.onOpen() threw an exception", e);
                try {
                    wsHandler.onError(wsSession, e);
                } catch (Throwable ignored) {
                }
            }
        }

        @Override
        public void onConnectionOpen(NetChannel channel) {
            boolean accepted = connectionManager.tryRegister(channel);
            if (!accepted) {
                logger.debug("Connection limit reached; closing channel=" + channel.getChannelId());
                channel.close();
                return;
            }

            eventBus.fireConnectionOpened(channel.getChannelId(), channel.getRemoteAddr());
        }

        @Override
        public void onConnectionClose(NetChannel channel) {
            connectionManager.unregister(channel);
            eventBus.fireConnectionClosed(channel.getChannelId(), channel.getRemoteAddr());
        }
    }

    // =========================================================================
    // IO-thread error helper
    // =========================================================================

    /**
     * Sends a minimal admission error after earlier HTTP/1 responses have been submitted.
     * HTTP/1 drains before closing; HTTP/2 ends only the rejected stream.
     */
    private static void sendIoError(ProtoContext ctx, ResponseSink sink, int code, String message) {
        try {
            String body = "<html><body><h1>" + code + " " + htmlEscape(message) + "</h1></body></html>";
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            DefaultHttpHeaders headers = new DefaultHttpHeaders();

            try {
                headers.setHeader(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.TEXT_HTML + "; charset=UTF-8");
                headers.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(bytes.length));
                if (sink.protocolVersion().majorVersion() < 2) {
                    headers.setHeader(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                }
                sink.sendHeaders(code, headers, false);
            } finally {
                headers.release();
            }
            sink.sendContent(ByteBuf.wrap(bytes), true);
            if (sink.protocolVersion().majorVersion() < 2) {
                ctx.getChannel().close();
            }
        } catch (IOException exhausted) {
            // The sink aborts only the affected HTTP/2 stream on failed admission.
            logger.debug("IO-thread error response could not obtain output capacity: " + exhausted.getMessage());
        } catch (Throwable t) {
            logger.warn("Failed to send IO-thread error response", t);
            ctx.getChannel().closeNow();
        }
    }

    private static String htmlEscape(String text) {
        if (text == null) {
            return "";
        }
        return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
    }
}
