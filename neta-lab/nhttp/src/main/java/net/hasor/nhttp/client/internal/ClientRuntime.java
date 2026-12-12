/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.client.internal;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoPartitionBuilder;
import net.hasor.neta.channel.routing.ProtoRoutingBuilder;
import net.hasor.neta.channel.routing.ProtoRoutingControl;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.routing.Http2OverTlsRoute;
import net.hasor.neta.codec.http.routing.HttpRouteKey;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import net.hasor.nhttp.client.*;
import net.hasor.nhttp.request.HttpObjectWriter;
import net.hasor.nhttp.request.Request;

/**
 * Internal client runtime that owns transport resources and request execution.
 * @author 赵永春 (zyc@hasor.net)
 */
public class ClientRuntime implements Closeable {
    private final HttpClientConfig           config;
    private final ClientDispatcher           dispatcher;
    private final NetManager                 netManager;
    private final Http2ClientTransport       http2Transport;
    private final HttpObjectWriter           requestWriter;
    private final ScheduledExecutorService   timeoutScheduler;
    private final AtomicBoolean              closed    = new AtomicBoolean(false);
    private final Set<BasicFuture<Response>> httpCalls = ConcurrentHashMap.newKeySet();

    public ClientRuntime(HttpClientConfig config) {
        this.config = config;
        this.dispatcher = new ClientDispatcher(config.getMaxConcurrentCalls(), config.getMaxConcurrentCallsPerHost());
        this.netManager = new NetManager();
        this.http2Transport = new Http2ClientTransport(this.netManager);
        this.requestWriter = HttpObjectWriter.singleExchange();
        this.timeoutScheduler = Executors.newSingleThreadScheduledExecutor(new ThreadFactory() {
            @Override
            public Thread newThread(Runnable r) {
                Thread thread = new Thread(r, "nhttp-client-timeout");
                thread.setDaemon(true);
                return thread;
            }
        });
    }

    public Future<Response> executeAsync(Request request) {
        final BasicFuture<Response> result = new BasicFuture<Response>();
        if (request == null) {
            result.failed(new IllegalArgumentException("request is null"));
            return result;
        }
        if (this.closed.get()) {
            result.failed(new IOException("client is closed"));
            return result;
        }

        this.httpCalls.add(result);
        result.onFinal(done -> this.httpCalls.remove(result));
        if (this.closed.get()) {
            result.failed(new IOException("client is closed"));
        } else {
            this.dispatcher.enqueue(routeKey(request.getUri()), result, () -> this.startHttp(request, result));
        }
        return result;
    }

    public Future<WebSocket> openWebSocket(Request request, WebSocketListener listener) {
        final BasicFuture<WebSocket> result = new BasicFuture<WebSocket>();
        if (request == null) {
            result.failed(new IllegalArgumentException("request is null"));
            return result;
        }
        if (this.closed.get()) {
            result.failed(new IOException("client is closed"));
            return result;
        }

        WebSocketListener actualListener = listener == null ? new WebSocketListener() {
        } : listener;
        this.dispatcher.enqueue(routeKey(request.getUri()), result, () -> this.startWebSocket(request, actualListener, result));
        return result;
    }

    @Override
    public void close() throws IOException {
        if (this.closed.compareAndSet(false, true)) {
            for (BasicFuture<Response> call : this.httpCalls) {
                call.failed(new IOException("client is closed"));
            }
            this.http2Transport.close();
            this.timeoutScheduler.shutdownNow();
            this.netManager.shutdown();
        }
    }

    static IOException asIOException(Throwable throwable) {
        if (throwable instanceof ExecutionException) {
            return asIOException(throwable.getCause());
        }
        if (throwable instanceof TimeoutException) {
            return new IOException(throwable);
        }
        if (throwable instanceof InterruptedException) {
            Thread.currentThread().interrupt();
            return new IOException(throwable);
        }
        if (throwable instanceof IOException) {
            return (IOException) throwable;
        }

        return new IOException(throwable);
    }

    private void startHttp(Request request, BasicFuture<Response> result) {
        if (result.isDone()) {
            return;
        }
        if (this.closed.get()) {
            result.failed(new IOException("client is closed"));
            return;
        }

        ProtocolPlan plan;
        try {
            plan = ProtocolPlan.http(request.getUri(), this.config);
        } catch (Throwable e) {
            result.failed(asIOException(e));
            return;
        }

        ExpectationRetry retry = ExpectationRetry.forRequest(request);
        if (retry == null) {
            new HttpExchange(request, plan, result).connect(true);
        } else {
            new HttpExpectationCall(plan, result, retry).start();
        }
    }

    private final class HttpExpectationCall {
        private final    ProtocolPlan                           plan;
        private final    BasicFuture<Response>                  result;
        private final    ExpectationRetry                       retry;
        private final    long                                   startedAt    = System.nanoTime();
        private final    long                                   timeoutNanos = TimeUnit.MILLISECONDS.toNanos(config.getCallTimeoutMillis());
        private final    AtomicReference<BasicFuture<Response>> active       = new AtomicReference<>();
        private volatile ScheduledFuture<?>                     deadline;

        private HttpExpectationCall(ProtocolPlan plan, BasicFuture<Response> result, ExpectationRetry retry) {
            this.plan = plan;
            this.result = result;
            this.retry = retry;
        }

        private void start() {
            this.result.onFinal(done -> {
                cancelTimer(this.deadline);
                this.retry.close();
                BasicFuture<Response> attempt = this.active.getAndSet(null);
                if (attempt != null) {
                    attempt.cancel();
                }
            });

            if (this.result.isDone()) {
                return;
            }
            this.deadline = timeoutScheduler.schedule(this::timeout, this.remainingNanos(), TimeUnit.NANOSECONDS);
            if (this.result.isDone()) {
                cancelTimer(this.deadline);
            } else {
                this.connect(this.retry.initialRequest());
            }
        }

        private long remainingNanos() {
            return this.timeoutNanos - (System.nanoTime() - this.startedAt);
        }

        private void timeout() {
            this.result.failed(new IOException("call timed out"));
        }

        private void connect(Request request) {
            if (this.result.isDone()) {
                return;
            }
            if (this.remainingNanos() <= 0) {
                this.timeout();
                return;
            }

            BasicFuture<Response> attempt = new BasicFuture<>();
            this.active.set(attempt);
            if (this.result.isDone()) {
                this.active.compareAndSet(attempt, null);
                attempt.cancel();
                return;
            }

            new HttpExchange(request, this.plan, attempt).connect(false);
            // Install after the transport's cleanup. Advance on a worker outside the attempt's future lock.
            attempt.onFinal(done -> {
                if (!this.result.isDone()) {
                    ((SoContextService) netManager.getContext()).submitSoTask(new SimpleTask(() -> this.complete(attempt)), null).onFailed(failure -> this.publishSchedulingFailure(failure.getCause()));
                }
            });
        }

        private void complete(BasicFuture<Response> attempt) {
            if (!this.active.compareAndSet(attempt, null) || this.result.isDone()) {
                return;
            }
            if (this.remainingNanos() <= 0) {
                this.timeout();
                return;
            }
            if (attempt.isCancelled()) {
                this.result.cancel();
                return;
            }
            if (attempt.getCause() != null) {
                this.result.failed(attempt.getCause());
                return;
            }

            Response response = attempt.getResult();
            Request next = this.retry.retryRequest(response.statusCode());
            if (next == null) {
                this.result.completed(response);
            } else {
                this.connect(next);
            }
        }

        private void publishSchedulingFailure(Throwable failure) {
            try {
                timeoutScheduler.execute(() -> this.result.failed(asIOException(failure)));
            } catch (RejectedExecutionException ignored) {
                // Runtime shutdown has already failed the outer call before stopping the scheduler.
            }
        }
    }

    private final class HttpExchange implements ProtoHandler<HttpObject, HttpObject>, Http2ClientTransport.Exchange<Response> {
        private final    Request                             request;
        private final    ProtocolPlan                        plan;
        private final    BasicFuture<Response>               result;
        private final    AtomicReference<ScheduledFuture<?>> connectTimer     = new AtomicReference<>();
        private final    AtomicReference<ScheduledFuture<?>> writeTimer       = new AtomicReference<>();
        private final    AtomicReference<ScheduledFuture<?>> readTimer        = new AtomicReference<>();
        private final    AtomicReference<ScheduledFuture<?>> callTimer        = new AtomicReference<>();
        private final    AtomicBoolean                       started          = new AtomicBoolean();
        private final    AtomicBoolean                       awaitingResponse = new AtomicBoolean(true);
        private final    Http1Upload                         http1Upload;
        private volatile Future<NetChannel>                  connecting;
        private volatile NetChannel                          channel;
        private volatile SubscribeHolder                     subscription;
        private volatile boolean                             connected;
        private volatile boolean                             tlsReady;

        private HttpExchange(Request request, ProtocolPlan plan, BasicFuture<Response> result) {
            this.request = request;
            this.plan = plan;
            this.result = result;
            this.http1Upload = plan.reusableRoute == null ? new Http1Upload() : null;
            result.onFinal(done -> this.cleanup());
        }

        private void connect(boolean scheduleCallTimeout) {
            try {
                this.schedule(this.connectTimer, config.getConnectTimeoutMillis(), "connect timed out");
                if (scheduleCallTimeout) {
                    this.schedule(this.callTimer, config.getCallTimeoutMillis(), "call timed out");
                }
                if (this.result.isDone()) {
                    return;
                }

                if (this.plan.reusableRoute != null) {
                    http2Transport.execute(this.plan.reusableRoute, this.request, this.result, this);
                    return;
                }

                this.connecting = netManager.connectAsync(this.plan.remoteAddress, httpInitializer(this.plan, this), TcpProvider.newConfig());
                this.connecting.onCompleted(done -> {
                    if (!this.plan.secure) {
                        this.attach(done.getResult());
                    }
                    this.connected = true;
                    this.tryStart();
                }).onFailed(done -> this.result.failed(asIOException(done.getCause())));
                if (this.result.isDone()) {
                    this.cleanup();
                }
            } catch (Throwable e) {
                this.result.failed(asIOException(e));
            }
        }

        @Override
        public void beforeWrite(Http1Upload upload) {
            cancelTimer(this.connectTimer.get());
            this.scheduleWrite(upload);
        }

        @Override
        public void written() {
            this.uploadCompleted(null);
        }

        @Override
        public void responseReceived() {
            this.awaitingResponse.set(false);
            cancelTimer(this.readTimer.get());
        }

        @Override
        public Throwable failure(Throwable failure) {
            return asIOException(failure);
        }

        private void attach(NetChannel channel) {
            this.channel = channel;
            channel.onClose(closed -> this.result.failed(new IOException("channel closed before response completed")));
            this.subscription = channel.subscribe(payload -> payload.isInbound() || payload.getError() != null, SubscribeMode.SYNC, payload -> {
                if (payload.getError() != null) {
                    this.result.failed(asIOException(payload.getError()));
                } else if (payload.getData() instanceof FullHttpResponse response) {
                    if (this.result.isDone() || response.streamId() != 0) {
                        response.release();
                        return;
                    }
                    if (response.isBad()) {
                        IOException failure = new IOException("Invalid HTTP response: " + response.badReason());
                        response.release();
                        this.result.failed(failure);
                        return;
                    }

                    int status = response.status().code();
                    if (status >= 100 && status < 200 && status != 101) {
                        response.release();
                        return;
                    }

                    this.responseReceived();
                    Response snapshot;
                    try {
                        snapshot = this.response(response);
                    } catch (HttpProtocolException failure) {
                        this.result.failed(asIOException(failure));
                        return;
                    }
                    this.result.completed(snapshot);
                }
            });
            // A terminal callback can run before either resource has been published.
            if (this.result.isDone()) {
                this.cleanup();
            }
        }

        @Override
        public Response response(FullHttpResponse response) {
            return Response.of(this.request.getUri(), this.request.method(), response, config.getMaxContentLength());
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
            while (src.hasMore() && dst.hasSlot()) {
                dst.offerMessage(src.takeMessage());
            }
            return ProtoStatus.Next;
        }

        private void onTlsReady() {
            this.tlsReady = true;
            this.tryStart();
        }

        private void tryStart() {
            boolean waitingForTransport = !this.connected || (this.plan.secure && !this.tlsReady);
            if (waitingForTransport || this.result.isDone() || !this.started.compareAndSet(false, true)) {
                return;
            }

            cancelTimer(this.connectTimer.get());
            // Handshake events run inside the pipeline; application sends must start outside it.
            if (NetChannel.isCurrentThreadInPipeline(this.channel)) {
                ((SoContextService) netManager.getContext()).submitSoTask(new SimpleTask(this::sendRequest), null).onFailed(done -> this.result.failed(asIOException(done.getCause())));
            } else {
                this.sendRequest();
            }
        }

        private void sendRequest() {
            if (this.result.isDone()) {
                return;
            }

            RequestBatch batch = null;
            try {
                HttpVersion version = resolveRequestVersion(this.channel, this.plan);
                this.scheduleWrite(this.http1Upload);
                if (this.result.isDone()) {
                    return;
                }

                HttpObject[] objects = requestWriter.write(this.request, version, this.plan.supportsHttp11(this.channel));
                batch = new RequestBatch(objects);
                // Body preparation can run user code while cancellation or a deadline completes the call.
                if (this.result.isDone()) {
                    batch.release();
                    return;
                }

                this.http1Upload.send(this.channel, batch).whenComplete((ignored, failure) -> this.uploadCompleted(failure));
            } catch (Throwable e) {
                if (batch != null) {
                    batch.releaseIfUnclaimed();
                }
                this.result.failed(asIOException(e));
            }
        }

        private void scheduleWrite(Http1Upload upload) {
            long timeout = config.getWriteTimeoutMillis();
            if (upload == null || timeout <= 0) {
                this.schedule(this.writeTimer, timeout, "request write timed out");
                return;
            }

            this.writeTimer.set(timeoutScheduler.schedule(() -> {
                IOException failure = new IOException("request write timed out");
                if (upload.fail(failure)) {
                    this.result.failed(failure);
                }
            }, timeout, TimeUnit.MILLISECONDS));
            if (this.result.isDone()) {
                cancelTimer(this.writeTimer.get());
            }
        }

        private void uploadCompleted(Throwable failure) {
            cancelTimer(this.writeTimer.get());
            if (failure != null) {
                this.result.failed(asIOException(failure));
            } else {
                this.scheduleRead();
            }
        }

        private void scheduleRead() {
            if (this.result.isDone() || !this.awaitingResponse.get()) {
                return;
            }

            this.readTimer.set(timeoutScheduler.schedule(() -> {
                if (this.awaitingResponse.compareAndSet(true, false)) {
                    this.result.failed(new SocketTimeoutException("response read timed out"));
                }
            }, config.getReadTimeoutMillis(), TimeUnit.MILLISECONDS));
            if (this.result.isDone() || !this.awaitingResponse.get()) {
                cancelTimer(this.readTimer.get());
            }
        }

        private void schedule(AtomicReference<ScheduledFuture<?>> timer, long millis, String message) {
            timer.set(scheduleFailure(this.result, millis, new IOException(message)));
            if (this.result.isDone()) {
                cancelTimer(timer.get());
            }
        }

        private void cleanup() {
            cancelTimer(this.connectTimer.get());
            cancelTimer(this.readTimer.get());
            cancelTimer(this.callTimer.get());

            if (this.plan.reusableRoute != null) {
                cancelTimer(this.writeTimer.get());
                return;
            }

            Future<NetChannel> pending = this.connecting;
            if (pending != null) {
                pending.cancel();
            }
            SubscribeHolder holder = this.subscription;
            if (holder != null) {
                holder.unSubscribe();
            }
            NetChannel current = this.channel;
            boolean timedOut = current != null && this.result.getCause() instanceof SocketTimeoutException;
            if (timedOut && this.http1Upload.sentNormally() && this.http1Upload.closeAfterSending(() -> safeClose(current), current::closeNow)) {
                cancelTimer(this.writeTimer.get());
                return;
            }

            if (this.result.isCancelled() || this.result.getCause() != null) {
                this.http1Upload.cancel();
                cancelTimer(this.writeTimer.get());
                if (current != null) {
                    // Completion listeners hold the result monitor. Close outside that callback's locks.
                    ((SoContextService) netManager.getContext()).submitSoTask(new SimpleTask(current::closeNow), null);
                }
            } else if (current != null && !this.http1Upload.closeAfterSending(() -> safeClose(current), current::closeNow)) {
                cancelTimer(this.writeTimer.get());
                safeClose(current);
            }
        }
    }

    private void startWebSocket(Request request, WebSocketListener listener, BasicFuture<WebSocket> result) {
        if (result.isDone()) {
            return;
        }

        final AtomicReference<java.net.http.WebSocket> rawWebSocketRef = new AtomicReference<java.net.http.WebSocket>();
        final AtomicReference<JdkWebSocket> webSocketRef = new AtomicReference<JdkWebSocket>();
        final AtomicReference<ScheduledFuture<?>> connectTimerRef = new AtomicReference<ScheduledFuture<?>>();
        final AtomicReference<ScheduledFuture<?>> openTimerRef = new AtomicReference<ScheduledFuture<?>>();

        connectTimerRef.set(this.scheduleFailure(result, this.config.getConnectTimeoutMillis(), new IOException("connect timed out")));
        openTimerRef.set(this.scheduleFailure(result, this.config.getWebSocketOpenTimeoutMillis(), new IOException("websocket open timed out")));
        result.onFinal(done -> {
            this.cancelTimer(connectTimerRef.get());
            this.cancelTimer(openTimerRef.get());
        });
        result.onFailed(done -> {
            JdkWebSocket webSocket = webSocketRef.get();
            if (webSocket != null) {
                webSocket.fireFailure(done.getCause());
            } else {
                this.safeFailure(listener, null, done.getCause());
            }
            java.net.http.WebSocket rawWebSocket = rawWebSocketRef.get();
            if (rawWebSocket != null) {
                rawWebSocket.abort();
            }
        }).onCancel(done -> {
            java.net.http.WebSocket rawWebSocket = rawWebSocketRef.get();
            if (rawWebSocket != null) {
                rawWebSocket.abort();
            }
        });

        try {
            Map<String, List<String>> outboundHeaders = RefererPolicy.outboundHeaders(request);
            java.net.http.HttpClient.Builder clientBuilder = java.net.http.HttpClient.newBuilder().connectTimeout(Duration.ofMillis(this.config.getConnectTimeoutMillis()));
            java.net.http.WebSocket.Builder builder = clientBuilder.build().newWebSocketBuilder().connectTimeout(Duration.ofMillis(this.config.getWebSocketOpenTimeoutMillis()));

            List<String> subProtocols = new ArrayList<String>();

            for (Map.Entry<String, List<String>> entry : outboundHeaders.entrySet()) {
                String name = entry.getKey();
                if (StringUtils.equalsIgnoreCase(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, name)) {
                    for (String value : entry.getValue()) {
                        if (StringUtils.isBlank(value)) {
                            continue;
                        }
                        for (String item : value.split(",")) {
                            String protocol = StringUtils.trimToEmpty(item);
                            if (StringUtils.isNotBlank(protocol)) {
                                subProtocols.add(protocol);
                            }
                        }
                    }
                    continue;
                }

                for (String value : entry.getValue()) {
                    builder.header(name, value);
                }
            }
            if (!subProtocols.isEmpty()) {
                builder.subprotocols(subProtocols.get(0), subProtocols.subList(1, subProtocols.size()).toArray(new String[0]));
            }

            builder.buildAsync(request.getUri(), new java.net.http.WebSocket.Listener() {
                private final StringBuilder         textBuffer   = new StringBuilder();
                private final ByteArrayOutputStream binaryBuffer = new ByteArrayOutputStream();

                @Override
                public void onOpen(java.net.http.WebSocket webSocket) {
                    rawWebSocketRef.set(webSocket);
                    JdkWebSocket wrapped = new JdkWebSocket(request, webSocket, listener, ClientRuntime.this.config.getWriteTimeoutMillis());
                    webSocketRef.set(wrapped);
                    result.completed(wrapped);
                    wrapped.fireOpen();
                    webSocket.request(1);
                }

                @Override
                public CompletableFuture<?> onText(java.net.http.WebSocket webSocket, CharSequence data, boolean last) {
                    this.textBuffer.append(data);
                    if (last) {
                        JdkWebSocket wrapped = webSocketRef.get();
                        if (wrapped != null) {
                            wrapped.fireText(this.textBuffer.toString());
                        }
                        this.textBuffer.setLength(0);
                    }
                    webSocket.request(1);
                    return CompletableFuture.completedFuture(null);
                }

                @Override
                public CompletableFuture<?> onBinary(java.net.http.WebSocket webSocket, ByteBuffer data, boolean last) {
                    byte[] bytes = new byte[data.remaining()];
                    data.get(bytes);
                    this.binaryBuffer.write(bytes, 0, bytes.length);
                    if (last) {
                        JdkWebSocket wrapped = webSocketRef.get();
                        if (wrapped != null) {
                            wrapped.fireBinary(this.binaryBuffer.toByteArray());
                        }
                        this.binaryBuffer.reset();
                    }
                    webSocket.request(1);
                    return CompletableFuture.completedFuture(null);
                }

                @Override
                public CompletableFuture<?> onPing(java.net.http.WebSocket webSocket, ByteBuffer message) {
                    byte[] bytes = new byte[message.remaining()];
                    message.get(bytes);
                    JdkWebSocket wrapped = webSocketRef.get();
                    if (wrapped != null) {
                        wrapped.firePing(bytes);
                    }
                    webSocket.request(1);
                    return CompletableFuture.completedFuture(null);
                }

                @Override
                public CompletableFuture<?> onPong(java.net.http.WebSocket webSocket, ByteBuffer message) {
                    byte[] bytes = new byte[message.remaining()];
                    message.get(bytes);
                    JdkWebSocket wrapped = webSocketRef.get();
                    if (wrapped != null) {
                        wrapped.firePong(bytes);
                    }
                    webSocket.request(1);
                    return CompletableFuture.completedFuture(null);
                }

                @Override
                public CompletableFuture<?> onClose(java.net.http.WebSocket webSocket, int statusCode, String reason) {
                    JdkWebSocket wrapped = webSocketRef.get();
                    if (wrapped != null) {
                        wrapped.markClosed();
                        wrapped.fireClosing(statusCode, reason);
                        wrapped.fireClosed(statusCode, reason);
                    } else if (!result.isDone()) {
                        result.failed(new IOException("websocket closed before open completed"));
                    }
                    return CompletableFuture.completedFuture(null);
                }

                @Override
                public void onError(java.net.http.WebSocket webSocket, Throwable error) {
                    if (!result.isDone()) {
                        result.failed(asIOException(error));
                        return;
                    }

                    JdkWebSocket wrapped = webSocketRef.get();
                    if (wrapped != null) {
                        wrapped.fireFailure(error);
                    }
                }
            }).whenComplete((ws, error) -> {
                if (error != null && !result.isDone()) {
                    result.failed(asIOException(error));
                }
            });
        } catch (Throwable e) {
            result.failed(asIOException(e));
        }
    }

    private void dispatchWebSocketPayload(Request request, NetChannel channel, WebSocketListener listener, AtomicReference<RealWebSocket> webSocketRef, AtomicReference<SubscribeHolder> subscriptionRef, BasicFuture<WebSocket> result, PlayLoad payload) {
        if (payload.getError() != null) {
            if (!result.isDone()) {
                result.failed(asIOException(payload.getError()));
            } else {
                RealWebSocket webSocket = webSocketRef.get();
                if (webSocket != null) {
                    webSocket.fireFailure(payload.getError());
                } else {
                    this.safeFailure(listener, null, payload.getError());
                }
            }
            return;
        }

        Object message = payload.getData();
        if (message instanceof WebSocketHandshakeEvent handshakeEvent) {
            try {
                RealWebSocket webSocket = new RealWebSocket(request, channel, handshakeEvent.streamId(), handshakeEvent.subProtocol(), listener, this.config.getWriteTimeoutMillis());
                webSocketRef.set(webSocket);
                result.completed(webSocket);
                webSocket.fireOpen();
            } finally {
                handshakeEvent.release();
            }
            return;
        }

        if (message instanceof FullHttpResponse response) {
            IOException error = new IOException("websocket handshake rejected: " + response.status().code() + " " + response.status().reasonPhrase());
            response.release();
            if (!result.isDone()) {
                result.failed(error);
            } else {
                RealWebSocket webSocket = webSocketRef.get();
                if (webSocket != null) {
                    webSocket.fireFailure(error);
                }
            }
            return;
        }

        RealWebSocket webSocket = webSocketRef.get();
        if (message instanceof TextWebSocketMessage textMessage) {
            try {
                if (webSocket != null) {
                    webSocket.fireText(new String(textMessage.content().asByteArray(), StandardCharsets.UTF_8));
                }
            } finally {
                textMessage.release();
            }
            return;
        }

        if (message instanceof BinaryWebSocketMessage binaryMessage) {
            try {
                if (webSocket != null) {
                    webSocket.fireBinary(binaryMessage.content().asByteArray());
                }
            } finally {
                binaryMessage.release();
            }
            return;
        }

        if (message instanceof PingWebSocketEvent pingEvent) {
            try {
                if (webSocket != null) {
                    webSocket.firePing(pingEvent.content().asByteArray());
                }
            } finally {
                pingEvent.release();
            }
            return;
        }

        if (message instanceof PongWebSocketEvent pongEvent) {
            try {
                if (webSocket != null) {
                    webSocket.firePong(pongEvent.content().asByteArray());
                }
            } finally {
                pongEvent.release();
            }
            return;
        }

        if (message instanceof WebSocketCloseEvent closeEvent) {
            try {
                if (webSocket != null) {
                    webSocket.markClosed();
                    webSocket.fireClosing(closeEvent.statusCode(), closeEvent.reason());
                    webSocket.fireClosed(closeEvent.statusCode(), closeEvent.reason());
                }
            } finally {
                closeEvent.release();
                SubscribeHolder subscribeHolder = subscriptionRef.get();
                if (subscribeHolder != null) {
                    subscribeHolder.unSubscribe();
                }
                this.safeClose(channel);
            }
        }
    }

    private ScheduledFuture<?> scheduleFailure(BasicFuture<?> result, long timeoutMillis, IOException exception) {
        return this.timeoutScheduler.schedule(() -> result.failed(exception), timeoutMillis, TimeUnit.MILLISECONDS);
    }

    private void cancelTimer(ScheduledFuture<?> future) {
        if (future != null) {
            future.cancel(false);
        }
    }

    private void sendWebSocketHandshake(NetChannel channel, ProtocolPlan plan, FullHttpRequest handshakeRequest, BasicFuture<WebSocket> result) {
        if (this.useDirectHttp1WebSocket(plan)) {
            channel.sendData(handshakeRequest, "ws-client").onFailed(sendFuture -> result.failed(asIOException(sendFuture.getCause())));
            return;
        }

        if (handshakeRequest.protocolVersion().majorVersion() == 2) {
            channel.sendData(handshakeRequest).onFailed(sendFuture -> result.failed(asIOException(sendFuture.getCause())));
            return;
        }

        DefaultHttpRequest requestLine = new DefaultHttpRequest(handshakeRequest);
        DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders(handshakeRequest);
        DefaultLastHttpContent lastContent = new DefaultLastHttpContent(ByteBuf.EMPTY);
        handshakeRequest.release();

        channel.sendData(requestLine).onCompleted(step1 -> {
            channel.sendData(headers).onCompleted(step2 -> {
                channel.sendData(lastContent).onFailed(sendFuture -> result.failed(asIOException(sendFuture.getCause())));
            }).onFailed(sendFuture -> result.failed(asIOException(sendFuture.getCause())));
        }).onFailed(sendFuture -> result.failed(asIOException(sendFuture.getCause())));
    }

    private boolean useDirectHttp1WebSocket(ProtocolPlan plan) {
        return plan.versionPolicy == HttpVersionPolicy.HTTP_1_1 || !plan.secure;
    }

    private FullHttpRequest websocketHandshake(Request request, NetChannel channel, ProtocolPlan plan) throws IOException {
        HttpVersion requestVersion = this.resolveRequestVersion(channel, plan);
        DefaultHttpHeaders headers = new DefaultHttpHeaders();

        for (Map.Entry<String, List<String>> entry : request.allHeaders().entrySet()) {
            for (String value : entry.getValue()) {
                headers.addHeader(entry.getKey(), value);
            }
        }
        if (requestVersion.majorVersion() == 2) {
            return WebSocketUtils.createHttp2Handshake(this.config.getWebSocketVersion(), request.getUri().toString(), headers);
        }

        return WebSocketUtils.createHandshake(this.config.getWebSocketVersion(), request.getUri().toString(), headers);
    }

    private HttpVersion resolveRequestVersion(NetChannel channel, ProtocolPlan plan) throws IOException {
        if (!plan.secure) {
            return plan.preferredVersion;
        }
        if (plan.versionPolicy == HttpVersionPolicy.HTTP_1_1) {
            return HttpVersion.HTTP_1_1;
        }

        SslContext sslContext = channel.findProtoContext(SslContext.class);
        String protocol = sslContext != null ? sslContext.getApplicationProtocol() : null;
        if (StringUtils.equals("h2", protocol)) {
            return HttpVersion.HTTP_2_0;
        }
        if (plan.versionPolicy == HttpVersionPolicy.HTTP_2) {
            throw new IOException("HTTP/2 requires TLS ALPN negotiation of h2");
        }

        return HttpVersion.HTTP_1_1;
    }

    private ProtoInitializer httpInitializer(ProtocolPlan plan, HttpExchange exchange) {
        return ctx -> {
            if (plan.secure) {
                SslDuplex ssl = new SslDuplex(plan.sslConfig) {
                    @Override
                    public void onActive(ProtoContext context) throws Exception {
                        exchange.attach((NetChannel) context.getChannel());
                        if (!exchange.result.isDone()) {
                            super.onActive(context);
                        }
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
                        boolean propagate = super.onEvent(context, event, isRcv);
                        if (isRcv && event.getData() instanceof SslHandshakeEvent && ((SslHandshakeEvent) event.getData()).isComplete()) {
                            exchange.onTlsReady();
                        }
                        return propagate;
                    }
                };
                ProtoHelper.standard().nextDuplex("ssl", ssl).nextDuplex("http-codec", new HttpClientDuplex(false)).nextDecoder("http-aggregator", exchange.http1Upload.responseAggregator(this.config.getMaxContentLength())).config(ctx);
            } else {
                ProtoHelper.standard().nextDuplex("http-codec", new HttpClientDuplex(false)).nextDecoder("http-aggregator", exchange.http1Upload.responseAggregator(this.config.getMaxContentLength())).config(ctx);
            }
            ctx.addLast("http-call", exchange, RequestBatch.ENCODER);
        };
    }

    private ProtoInitializer websocketInitializer(ProtocolPlan plan) {
        return ctx -> {
            Http2Settings h2Settings = Http2Settings.defaultLocalSettings(false).enablePush(false);
            if (this.useDirectHttp1WebSocket(plan)) {
                if (plan.secure) {
                    ProtoHelper.standard().nextDuplex("ssl", new SslDuplex(plan.sslConfig)).nextDuplex("http-client", new HttpClientDuplex()).nextDuplex("ws-client", new WebSocketClientHandshakeDuplex(this.config.getWebSocketVersion())).nextDuplex("ws-frame", new WebSocketFrameDuplex(this.config.getWebSocketVersion())).nextDuplex("ws-message", new WebSocketMessageDuplex()).config(ctx);
                } else {
                    ProtoHelper.standard().nextDuplex("http-client", new HttpClientDuplex()).nextDuplex("ws-client", new WebSocketClientHandshakeDuplex(this.config.getWebSocketVersion())).nextDuplex("ws-frame", new WebSocketFrameDuplex(this.config.getWebSocketVersion())).nextDuplex("ws-message", new WebSocketMessageDuplex()).config(ctx);
                }
                return;
            }

            if (plan.secure && plan.versionPolicy == HttpVersionPolicy.AUTO) {
                ProtoHelper.standard().nextDuplex("ssl", new SslDuplex(plan.sslConfig)).nextRouteAsStatic("alpn", new Http2OverTlsRoute(), routing -> {
                    routing.branch(HttpRouteKey.BRANCH_H1, branch -> branch.nextDuplex("http-client", new HttpClientDuplex()).nextDuplex("client-route", this.newHttp1WebSocketRoute()));
                    routing.branch(HttpRouteKey.BRANCH_H2, branch -> branch.nextDuplex("h2-frame", new Http2FrameDuplex(false, h2Settings)).nextDuplex("h2-message", new Http2ObjectDuplex(false, h2Settings)).nextPartition("h2-stream", new Http2ObjectPartitionSelector(), this::configureHttp2WebSocketPartitions));
                }).config(ctx);
                return;
            }

            if (plan.secure) {
                if (plan.versionPolicy == HttpVersionPolicy.HTTP_2) {
                    ProtoHelper.standard().nextDuplex("ssl", new SslDuplex(plan.sslConfig)).nextDuplex("h2-frame", new Http2FrameDuplex(false, h2Settings)).nextDuplex("h2-message", new Http2ObjectDuplex(false, h2Settings)).nextPartition("h2-stream", new Http2ObjectPartitionSelector(), this::configureHttp2WebSocketPartitions).config(ctx);
                } else {
                    ProtoHelper.standard().nextDuplex("ssl", new SslDuplex(plan.sslConfig)).nextDuplex("http-client", new HttpClientDuplex()).nextDuplex("client-route", this.newHttp1WebSocketRoute()).config(ctx);
                }
                return;
            }

            if (plan.versionPolicy == HttpVersionPolicy.HTTP_2) {
                ProtoHelper.standard().nextDuplex("h2-frame", new Http2FrameDuplex(false, h2Settings)).nextDuplex("h2-message", new Http2ObjectDuplex(false, h2Settings)).nextPartition("h2-stream", new Http2ObjectPartitionSelector(), this::configureHttp2WebSocketPartitions).config(ctx);
            } else {
                ProtoHelper.standard().nextDuplex("http-client", new HttpClientDuplex()).nextDuplex("client-route", this.newHttp1WebSocketRoute()).config(ctx);
            }
        };
    }

    private void configureHttp2WebSocketPartitions(ProtoPartitionBuilder<HttpObject, HttpObject> partition) {
        Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
        partition.policy(policy).byDefault(partitionCtx -> partitionCtx.addLast("h2-control-events", new Http2ObjectStreamManager(partition.control(), policy))).byInitializer(partitionCtx -> {
            final ProtoRoutingControl[] routingControl = new ProtoRoutingControl[1];
            ProtoRoutingBuilder<HttpObject, HttpObject> routing = ProtoHelper.<HttpObject, HttpObject>typedRoutingAsDefault(HttpRouteKey.BRANCH_H1, branchCtx -> {
                branchCtx.addLast("ws-over-http", new WebSocketClientUpgradeRouteDuplex(routingControl[0], this.config.getWebSocketVersion(), HttpRouteKey.BRANCH_SOCKET));
                branchCtx.addLast("http-agg", new HttpClientDuplexAggregator(this.config.getMaxContentLength()));
            }).branchByInitializer(HttpRouteKey.BRANCH_SOCKET, branchCtx -> {
                branchCtx.addLast("ws-frame", new WebSocketFrameDuplex(this.config.getWebSocketVersion()));
                branchCtx.addLast("ws-message", new WebSocketMessageDuplex());
            });
            routingControl[0] = routing.control();
            partitionCtx.addLast("client-route", routing.build());
        });
    }

    private ProtoDuplex<HttpObject, ?, ?, HttpObject> newHttp1WebSocketRoute() {
        final ProtoRoutingControl[] routingControl = new ProtoRoutingControl[1];
        ProtoRoutingBuilder<HttpObject, HttpObject> routing = ProtoHelper.<HttpObject, HttpObject>typedRoutingAsDefault(HttpRouteKey.BRANCH_H1, branchCtx -> {
            branchCtx.addLast("ws-over-http", new WebSocketClientUpgradeRouteDuplex(routingControl[0], this.config.getWebSocketVersion(), HttpRouteKey.BRANCH_SOCKET));
            branchCtx.addLastDecoder("http-aggregator", new HttpResponseAggregator(this.config.getMaxContentLength()));
        }).branchByInitializer(HttpRouteKey.BRANCH_SOCKET, branchCtx -> {
            branchCtx.addLast("ws-frame", new WebSocketFrameDuplex(this.config.getWebSocketVersion()));
            branchCtx.addLast("ws-message", new WebSocketMessageDuplex());
        });
        routingControl[0] = routing.control();
        return routing.build();
    }

    private void safeClose(NetChannel channel) {
        if (channel == null) {
            return;
        }
        try {
            channel.close();
        } catch (Throwable ignored) {
        }
    }

    private void safeFailure(WebSocketListener listener, RealWebSocket webSocket, Throwable error) {
        try {
            listener.onFailure(webSocket, error);
        } catch (Throwable ignored) {
        }
    }

    private static String routeKey(URI uri) {
        if (uri == null) {
            return "unknown";
        }

        String host = StringUtils.trimToEmpty(uri.getHost());
        String scheme = StringUtils.trimToEmpty(uri.getScheme());
        int port = uri.getPort();
        if (port < 0) {
            if (StringUtils.equalsIgnoreCase("https", scheme) || StringUtils.equalsIgnoreCase("wss", scheme)) {
                port = 443;
            } else {
                port = 80;
            }
        }
        return scheme + "://" + host + ":" + port;
    }

    private static SslConfig copySslConfig(SslConfig source, URI uri, HttpVersionPolicy versionPolicy) {
        SslConfig target = Http2ConnectionKey.copyTlsOptions(source);

        // Check for explicitly supplied TLS context, stores and factories.
        if (target.getSslContext() == null && target.getKeyStore() == null && target.getKeyManagerFactory() == null && target.getAuthType() == null &&
                // Check for in-memory key material.
                target.getCertChainDirect() == null && target.getPrivateKeyDirect() == null &&
                // Check for key material configured as resources.
                StringUtils.isBlank(target.getJksResource()) && StringUtils.isBlank(target.getPemCertChain()) && StringUtils.isBlank(target.getPemPrivate())) {
            try {
                TrustManager[] trust = target.getTrustManagerFactory() == null ? target.getTrustManagers() : target.getTrustManagerFactory().getTrustManagers();
                SSLContext context = SSLContext.getInstance("TLS");
                context.init(null, trust, null);
                target.setSslContext(context);
            } catch (Throwable e) {
                throw new IllegalStateException("init client SSLContext failed", e);
            }
        }

        // Neither a custom SNI nor a Host header may replace the URI's reference identity.
        target.setPeerHost(uri.getHost());
        target.setSniHostName(uri.getHost());
        target.setEndpointAlgorithm("HTTPS");
        if (versionPolicy == HttpVersionPolicy.HTTP_2) {
            target.setAppProtocol(new String[] { "h2" });
        } else if (versionPolicy == HttpVersionPolicy.HTTP_1_1) {
            target.setAppProtocol(new String[] { "http/1.1" });
        } else {
            target.setAppProtocol(new String[] { "h2", "http/1.1" });
        }
        return target;
    }

    private static class ProtocolPlan {
        private final boolean                    secure;
        private final HttpVersionPolicy          versionPolicy;
        private final HttpVersion                preferredVersion;
        private final InetSocketAddress          remoteAddress;
        private final SslConfig                  sslConfig;
        private final Http2ClientTransport.Route reusableRoute;

        private ProtocolPlan(URI uri, HttpClientConfig clientConfig, boolean secure, boolean allowConnectionReuse) {
            if (uri == null || StringUtils.isBlank(uri.getHost())) {
                throw new IllegalArgumentException("uri host must not be blank: " + uri);
            }

            this.secure = secure;
            HttpVersionPolicy policy = clientConfig.getVersionPolicy();
            this.preferredVersion = policy == HttpVersionPolicy.HTTP_2 ? HttpVersion.HTTP_2_0 : HttpVersion.HTTP_1_1;
            this.versionPolicy = policy;

            int port = uri.getPort();
            if (port < 0) {
                port = secure ? 443 : 80;
            }

            this.remoteAddress = new InetSocketAddress(uri.getHost(), port);
            SslConfig options = clientConfig.getSslConfig();
            boolean requireHttp2 = policy == HttpVersionPolicy.HTTP_2;
            boolean reusable = allowConnectionReuse && (requireHttp2 || (secure && policy == HttpVersionPolicy.AUTO));
            if (reusable && secure) {
                options = Http2ConnectionKey.copyTlsOptions(options);
            }

            this.sslConfig = secure ? copySslConfig(options, uri, policy) : null;
            if (reusable) {
                int maxContentLength = clientConfig.getMaxContentLength();
                Http2ConnectionKey key = Http2ConnectionKey.of(uri, secure ? options : null, requireHttp2, maxContentLength);
                this.reusableRoute = new Http2ClientTransport.Route(key, this.remoteAddress, this.sslConfig, !requireHttp2, maxContentLength);
            } else {
                this.reusableRoute = null;
            }
        }

        private boolean supportsHttp11(NetChannel channel) {
            if (this.versionPolicy == HttpVersionPolicy.HTTP_1_1) {
                return true;
            }

            SslContext ssl = this.secure ? channel.findProtoContext(SslContext.class) : null;
            return ssl != null && StringUtils.equals("http/1.1", ssl.getApplicationProtocol());
        }

        private static ProtocolPlan http(URI uri, HttpClientConfig clientConfig) {
            String scheme = uri.getScheme();
            if (!StringUtils.equalsIgnoreCase("http", scheme) && !StringUtils.equalsIgnoreCase("https", scheme)) {
                throw new IllegalArgumentException("unsupported HTTP scheme: " + scheme);
            }

            return new ProtocolPlan(uri, clientConfig, StringUtils.equalsIgnoreCase("https", scheme), true);
        }

        private static ProtocolPlan websocket(URI uri, HttpClientConfig clientConfig) {
            String scheme = uri.getScheme();
            if (!StringUtils.equalsIgnoreCase("ws", scheme) && !StringUtils.equalsIgnoreCase("wss", scheme)) {
                throw new IllegalArgumentException("unsupported WebSocket scheme: " + scheme);
            }

            return new ProtocolPlan(uri, clientConfig, StringUtils.equalsIgnoreCase("wss", scheme), false);
        }
    }
}
