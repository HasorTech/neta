/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.client.internal;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.JsseUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.routing.Http2OverTlsRoute;
import net.hasor.neta.codec.http.routing.HttpRouteKey;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import net.hasor.nhttp.request.HttpObjectWriter;
import net.hasor.nhttp.request.Request;

/** Owns the HTTP/2 connections and calls of a single client instance. */
public final class Http2ClientTransport implements AutoCloseable {
    private static final long IDLE_SECONDS  = 30;
    private static final long CLOSE_SECONDS = 3;

    private final NetManager                          netManager;
    private final SoContextService                    context;
    private final HttpObjectWriter                    writer        = HttpObjectWriter.singleExchange();
    private final ScheduledThreadPoolExecutor         owner;
    private final AtomicBoolean                       closed        = new AtomicBoolean();
    private final CompletableFuture<Void>             gracefulClose = new CompletableFuture<>();
    private final Map<Http2ConnectionKey, Connection> available     = new HashMap<>();
    private final Set<Connection>                     connections   = new LinkedHashSet<>();
    private final Set<Future<?>>                      draining      = new LinkedHashSet<>();

    public Http2ClientTransport(NetManager manager) {
        this.netManager = Objects.requireNonNull(manager, "manager");
        this.context = (SoContextService) manager.getContext();
        this.owner = new ScheduledThreadPoolExecutor(1, task -> {
            Thread thread = new Thread(task, "nhttp-h2-client");
            thread.setDaemon(true);
            return thread;
        });
        this.owner.setRemoveOnCancelPolicy(true);
        this.owner.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    public static final class Route {
        private final Http2ConnectionKey key;
        private final InetSocketAddress  address;
        private final SslConfig          ssl;
        private final boolean            allowHttp1;
        private final int                maxContentLength;

        public Route(Http2ConnectionKey key, InetSocketAddress address, SslConfig ssl, boolean allowHttp1, int maxContentLength) {
            this.key = Objects.requireNonNull(key, "key");
            this.address = Objects.requireNonNull(address, "address");
            this.ssl = ssl;
            this.allowHttp1 = allowHttp1;
            this.maxContentLength = maxContentLength;
        }
    }

    public interface Exchange<T> {
        default void connected() {
        }

        default void beforeWrite(Http1Upload upload) {
        }

        default void prepared() {
        }

        default void written() {
        }

        default void responseReceived() {
        }

        /** Takes ownership of the complete response, including when conversion fails. */
        T response(FullHttpResponse message);

        default Throwable failure(Throwable cause) {
            return cause instanceof IOException ? cause : new IOException(cause);
        }
    }

    public <T> void execute(Route route, Request request, BasicFuture<T> result, Exchange<T> exchange) {
        Call<T> call = new Call<>(route, request, result, exchange);
        result.onFinal(done -> {
            Outcome outcome;
            if (done.getCause() instanceof SocketTimeoutException) {
                outcome = Outcome.READ_TIMEOUT;
            } else {
                outcome = done.isCancelled() || done.getCause() != null ? Outcome.FAILED : Outcome.SUCCEEDED;
            }
            this.post(() -> {
                call.outcome = outcome;
                this.finish(call);
            });
        });
        if (this.closed.get() || !this.post(() -> this.admit(call))) {
            this.notifyFailure(call, new IOException("client is closed"));
        }
    }

    @Override
    public void close() {
        if (this.closed.compareAndSet(false, true)) {
            this.post(() -> {
                try {
                    for (Connection connection : new ArrayList<>(this.connections)) {
                        this.closeConnection(connection, new IOException("client is closed"), true);
                    }
                    List<CompletableFuture<Void>> closing = new ArrayList<>();
                    for (Future<?> operation : this.draining) {
                        CompletableFuture<Void> signal = new CompletableFuture<>();
                        operation.onFinal(done -> signal.complete(null));
                        closing.add(signal);
                    }
                    this.draining.clear();
                    CompletableFuture.allOf(closing.toArray(new CompletableFuture<?>[0])).thenRun(() -> this.gracefulClose.complete(null));
                } catch (Throwable failure) {
                    this.gracefulClose.completeExceptionally(failure);
                }
            });
            this.owner.shutdown();
        }

        // NetManager.shutdown force-closes its channels. Give their normal close a shared drain budget.
        try {
            this.gracefulClose.get(CLOSE_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException ignored) {
            // The client proceeds to the manager's bounded resource shutdown.
        }
    }

    private boolean post(Runnable action) {
        try {
            this.owner.execute(action);
            return true;
        } catch (RejectedExecutionException ignored) {
            return false;
        }
    }

    private void outsideOwner(Runnable action) {
        // Body producers and synchronous Future listeners can both run application code.
        AtomicBoolean started = new AtomicBoolean();
        Runnable once = () -> {
            if (started.compareAndSet(false, true)) {
                action.run();
            }
        };
        try {
            this.context.submitSoTask(new SimpleTask(once), null).onFinal(done -> {
                if (done.isCancelled() || done.getCause() != null) {
                    CompletableFuture.runAsync(once);
                }
            });
        } catch (RuntimeException e) {
            CompletableFuture.runAsync(once);
        }
    }

    private void admit(Call<?> call) {
        if (call.result.isDone()) {
            return;
        }
        if (this.closed.get()) {
            this.notifyFailure(call, new IOException("client is closed"));
            return;
        }

        Http2ConnectionKey key = call.route.key;
        for (Connection other : new ArrayList<>(this.available.values())) {
            if (!key.equals(other.route.key) && key.sameOrigin(other.route.key)) {
                this.retire(other);
                this.recycleIfEmpty(other);
            }
        }

        Connection connection = this.available.get(key);
        if (connection != null && connection.channel != null) {
            if (connection.channel.isClose()) {
                this.closeConnection(connection, new IOException("HTTP/2 connection closed"), false);
                connection = null;
            } else if (connection.channel.isInputClosed() || connection.channel.isOutputClosed()) {
                // Drain any complete response already queued before reporting the input closure.
                this.retire(connection);
                this.recycleIfEmpty(connection);
                connection = null;
            }
        }
        boolean dial = connection == null;
        if (dial) {
            connection = new Connection(call.route, call.request.getUri());
            this.available.put(key, connection);
            this.connections.add(connection);
        }
        this.cancelIdle(connection);
        connection.calls.add(call);
        call.connection = connection;
        call.tcpNotified = false;
        if (dial) {
            connection.connect();
        } else if (connection.channel != null) {
            this.notifyConnected(connection, call);
        }
    }

    private void connected(Connection connection, NetChannel channel) {
        if (connection.disposed || this.closed.get()) {
            channel.closeNow();
            return;
        }
        connection.channel = channel;
        channel.onClose(closedChannel -> this.post(() -> this.closeConnection(connection, new IOException("channel closed before response completed"), false)));
        for (Call<?> call : connection.calls) {
            this.notifyConnected(connection, call);
        }
        this.activate(connection);
    }

    private void notifyConnected(Connection connection, Call<?> call) {
        this.outsideOwner(() -> {
            if (call.result.isDone() || call.connection != connection) {
                return;
            }
            try {
                call.exchange.connected();
                this.post(() -> {
                    if (call.connection == connection) {
                        call.tcpNotified = true;
                        this.prepare(connection, call);
                    }
                });
            } catch (Throwable failure) {
                this.post(() -> this.failCall(connection, call, failure));
            }
        });
    }

    private void activate(Connection connection) {
        boolean waitingForHandshake = !connection.handshakeReady || connection.channel == null;
        if (waitingForHandshake || connection.version != null || connection.disposed) {
            return;
        }
        if (connection.route.ssl == null || StringUtils.equals("h2", connection.alpn)) {
            connection.version = HttpVersion.HTTP_2_0;
            for (Call<?> call : new ArrayList<>(connection.calls)) {
                this.prepare(connection, call);
            }
            return;
        }
        if (!connection.route.allowHttp1) {
            this.closeConnection(connection, new IOException("HTTP/2 requires TLS ALPN negotiation of h2"), true);
            return;
        }
        if (!StringUtils.isEmpty(connection.alpn) && !StringUtils.equals("http/1.1", connection.alpn) && !StringUtils.equals("http/1.0", connection.alpn)) {
            this.closeConnection(connection, new IOException("Unsupported HTTP ALPN protocol: " + connection.alpn), true);
            return;
        }

        // An AUTO dial selected HTTP/1. The first waiting call keeps this socket.
        // Remaining calls can negotiate their own channels while this exchange is in flight.
        connection.version = HttpVersion.HTTP_1_1;
        this.retire(connection);
        for (Call<?> call : new ArrayList<>(connection.calls)) {
            if (connection.http1Call == null && !call.result.isDone()) {
                connection.http1Call = call;
                this.prepare(connection, call);
            } else {
                this.detach(connection, call);
                this.admit(call);
            }
        }
        this.recycleIfEmpty(connection);
    }

    private void prepare(Connection connection, Call<?> call) {
        HttpVersion version = connection.version;
        boolean waitingForProtocol = version == null || !call.tcpNotified;
        if (waitingForProtocol || call.preparing || call.result.isDone()) {
            return;
        }
        call.preparing = true;
        Http1Upload upload = version == HttpVersion.HTTP_1_1 ? connection.http1Upload : null;
        boolean confirmedHttp11 = StringUtils.equals("http/1.1", connection.alpn);
        this.outsideOwner(() -> {
            if (call.result.isDone()) {
                return;
            }
            RequestBatch batch = null;
            try {
                call.exchange.beforeWrite(upload);
                if (!call.result.isDone()) {
                    HttpObject[] parts = this.writer.write(call.request, version, confirmedHttp11);
                    RequestBatch prepared = new RequestBatch(parts, call.result::isDone);
                    batch = prepared;
                    call.exchange.prepared();
                    if (!this.post(() -> this.send(connection, call, prepared))) {
                        prepared.releaseIfUnclaimed();
                    }
                }
            } catch (Throwable failure) {
                if (batch != null) {
                    batch.releaseIfUnclaimed();
                }
                this.post(() -> this.failCall(connection, call, failure));
            }
        });
    }

    private void peerSettings(Connection connection) {
        connection.peerPreface = true;
        for (Call<?> call : new ArrayList<>(connection.calls)) {
            RequestBatch pending = call.pendingBatch;
            if (pending != null) {
                call.pendingBatch = null;
                this.send(connection, call, pending);
            }
        }
    }

    private void send(Connection connection, Call<?> call, RequestBatch batch) {
        boolean connectionUnavailable = connection.disposed || call.connection != connection;
        if (connectionUnavailable || call.result.isDone() || call.terminal) {
            batch.releaseIfUnclaimed();
            return;
        }
        if (connection.goaway) {
            batch.releaseIfUnclaimed();
            this.failCall(connection, call, new IOException("HTTP/2 received GOAWAY before sending the request"));
            return;
        }

        if (connection.version == HttpVersion.HTTP_2_0 && !connection.peerPreface) {
            call.pendingBatch = batch;
            if (!connection.prefaceStarted) {
                // Start HTTP/2 once a prepared request can use the connection.
                connection.prefaceStarted = true;
                connection.channel.flush().onFinal(done -> {
                    Throwable failure = done.getCause();
                    if (done.isCancelled() || failure != null) {
                        this.post(() -> this.closeConnection(connection, failure == null ? new IOException("HTTP/2 preface cancelled") : failure, false));
                    }
                });
            }
            return;
        }

        NetChannel channel = connection.channel;
        call.sending = true;
        try {
            if (connection.version == HttpVersion.HTTP_2_0) {
                // Body preparation runs off the owner. Reserve IDs only in ready-to-send order.
                long streamId = connection.nextStreamId;
                connection.nextStreamId += 2;
                if (streamId > Integer.MAX_VALUE) {
                    batch.releaseIfUnclaimed();
                    this.failCall(connection, call, new IOException("HTTP/2 stream identifiers exhausted"));
                    return;
                }
                if (connection.nextStreamId > Integer.MAX_VALUE) {
                    this.retire(connection);
                }
                call.streamId = streamId;
                connection.streams.put(streamId, call);
                batch.assignStreamId(streamId);
                batch.send(channel).onFinal(done -> {
                    Throwable error = done.getCause();
                    boolean cancelled = done.isCancelled();
                    this.post(() -> this.sent(connection, call, error, cancelled));
                });
            } else {
                connection.http1Upload.send(channel, batch).whenComplete((ignored, failure) -> this.post(() -> this.sent(connection, call, failure, false)));
            }
        } catch (Throwable failure) {
            batch.releaseIfUnclaimed();
            this.sent(connection, call, failure, false);
        }
    }

    private void sent(Connection connection, Call<?> call, Throwable failure, boolean cancelled) {
        call.sending = false;
        if (call.connection != connection) {
            return;
        }
        if (failure != null || cancelled) {
            this.failCall(connection, call, failure == null ? new IOException("request send cancelled") : failure);
        } else if (connection.version == HttpVersion.HTTP_1_1) {
            call.outputEnded = true;
            this.notifyWritten(connection, call);
        }
        if (call.outcome != Outcome.PENDING) {
            this.finish(call);
        }
    }

    private void notifyWritten(Connection connection, Call<?> call) {
        this.outsideOwner(() -> {
            try {
                call.exchange.written();
            } catch (Throwable error) {
                this.post(() -> this.failCall(connection, call, error));
            }
        });
    }

    private void received(Connection connection, FullHttpResponse response) {
        Call<?> call = connection.version == HttpVersion.HTTP_1_1 ? connection.http1Call : connection.streams.get(response.streamId());
        if (call == null || call.terminal || call.result.isDone()) {
            response.release();
            return;
        }
        if (response.isBad()) {
            IOException failure = new IOException("Invalid HTTP response: " + response.badReason());
            response.release();
            this.failCall(connection, call, failure);
            return;
        }
        int status = response.status().code();
        if (status >= 100 && status < 200 && status != 101) {
            response.release();
            return;
        }
        try {
            call.exchange.responseReceived();
        } catch (Throwable failure) {
            response.release();
            this.failCall(connection, call, failure);
            return;
        }
        call.terminal = true;
        this.publishResponse(call, response);
    }

    private <T> void publishResponse(Call<T> call, FullHttpResponse response) {
        this.outsideOwner(() -> {
            if (call.result.isDone()) {
                response.release();
                return;
            }
            try {
                call.result.completed(call.exchange.response(response));
            } catch (Throwable failure) {
                call.result.failed(call.exchange.failure(failure));
            }
        });
    }

    private void reset(Connection connection, long streamId, long errorCode, boolean responseComplete) {
        Call<?> call = connection.streams.get(streamId);
        if (call != null) {
            call.reset = true;
            if (!responseComplete) {
                this.failCall(connection, call, new IOException("HTTP/2 stream " + streamId + " reset: " + errorCode));
            }
        }
    }

    private void goaway(Connection connection, long lastAcceptedId) {
        connection.goaway = true;
        this.retire(connection);
        for (Call<?> call : new ArrayList<>(connection.calls)) {
            if (call.streamId == 0 || call.streamId > lastAcceptedId) {
                call.reset = true;
                this.failCall(connection, call, new IOException("HTTP/2 received GOAWAY for stream " + call.streamId));
            }
        }
        this.recycleIfEmpty(connection);
    }

    private void failCall(Connection connection, Call<?> call, Throwable failure) {
        if (call.connection != connection || call.terminal) {
            return;
        }
        call.terminal = true;
        this.notifyFailure(call, failure);
    }

    private void notifyFailure(Call<?> call, Throwable failure) {
        this.outsideOwner(() -> call.result.failed(call.exchange.failure(failure)));
    }

    private void finish(Call<?> call) {
        Connection connection = call.connection;
        if (connection == null || call.outcome == Outcome.PENDING) {
            return;
        }
        boolean failed = call.outcome != Outcome.SUCCEEDED;
        if (!failed && call.sending && connection.version == HttpVersion.HTTP_1_1) {
            return;
        }

        this.detach(connection, call);
        if (connection.version == HttpVersion.HTTP_2_0) {
            if (connection.calls.isEmpty() && !connection.peerPreface) {
                // A TCP connection without the peer preface has no reusable HTTP/2 session.
                this.closeConnection(connection, null, false);
            } else if (call.streamId > 0 && !call.reset && (failed || !call.outputEnded)) {
                // A complete response can arrive before the peer grants the remaining upload credit.
                connection.channel.fireEvent(Http2ResetEvent.class, new Http2ResetEvent(call.streamId, Http2ErrorCode.CANCEL));
            }
        } else if (failed && connection.http1Call == call) {
            boolean graceful = call.outcome == Outcome.READ_TIMEOUT && call.outputEnded;
            this.closeConnection(connection, null, graceful);
        }
        this.recycleIfEmpty(connection);
    }

    private void detach(Connection connection, Call<?> call) {
        connection.calls.remove(call);
        connection.streams.remove(call.streamId);
        if (call.pendingBatch != null) {
            call.pendingBatch.releaseIfUnclaimed();
            call.pendingBatch = null;
        }
        call.connection = null;
    }

    private void retire(Connection connection) {
        this.available.remove(connection.route.key, connection);
        connection.retired = true;
    }

    private void recycleIfEmpty(Connection connection) {
        if (connection.disposed || !connection.calls.isEmpty()) {
            return;
        }
        if (connection.retired || connection.version == null) {
            this.closeConnection(connection, null, connection.version != null);
        } else if (!this.closed.get() && connection.idle == null) {
            connection.idle = this.owner.schedule(() -> this.closeConnection(connection, null, true), IDLE_SECONDS, TimeUnit.SECONDS);
        }
    }

    private void cancelIdle(Connection connection) {
        if (connection.idle != null) {
            connection.idle.cancel(false);
            connection.idle = null;
        }
    }

    private void closeConnection(Connection connection, Throwable failure, boolean graceful) {
        if (connection.disposed) {
            return;
        }
        this.retire(connection);
        this.cancelIdle(connection);
        this.connections.remove(connection);
        connection.disposed = true;
        if (connection.connecting != null) {
            connection.connecting.cancel();
        }
        for (Call<?> call : new ArrayList<>(connection.calls)) {
            this.detach(connection, call);
            if (!call.terminal && failure != null) {
                this.notifyFailure(call, failure);
            }
        }
        if (connection.channel != null) {
            if (graceful && connection.version != null) {
                if (connection.version == HttpVersion.HTTP_1_1 && failure != null) {
                    connection.http1Upload.cancel();
                }
                Future<?> closing = connection.channel.close();
                this.draining.add(closing);
                closing.onFinal(done -> this.post(() -> this.draining.remove(closing)));
            } else {
                connection.http1Upload.cancel();
                connection.channel.closeNow();
            }
        }
    }

    private enum Outcome {
        PENDING,
        SUCCEEDED,
        FAILED,
        READ_TIMEOUT
    }

    private static final class Call<T> {
        private final    Route          route;
        private final    Request        request;
        private final    BasicFuture<T> result;
        private final    Exchange<T>    exchange;
        private volatile Connection     connection;
        private          long           streamId;
        private          RequestBatch   pendingBatch;
        private          Outcome        outcome = Outcome.PENDING;
        private          boolean        tcpNotified;
        private          boolean        preparing;
        private          boolean        sending;
        private          boolean        reset;
        private          boolean        outputEnded;
        private          boolean        terminal;

        private Call(Route route, Request request, BasicFuture<T> result, Exchange<T> exchange) {
            this.route = route;
            this.request = request;
            this.result = result;
            this.exchange = exchange;
        }
    }

    private final class Connection implements ProtoHandler<HttpObject, HttpObject> {
        private final Route              route;
        private final URI                origin;
        private final Set<Call<?>>       calls        = new LinkedHashSet<>();
        private final Map<Long, Call<?>> streams      = new HashMap<>();
        private final Http1Upload        http1Upload  = new Http1Upload();
        private       NetChannel         channel;
        private       Future<NetChannel> connecting;
        private       ScheduledFuture<?> idle;
        private       Call<?>            http1Call;
        private       long               nextStreamId = 1;
        private       String             alpn;
        private       HttpVersion        version;
        private       boolean            handshakeReady;
        private       boolean            prefaceStarted;
        private       boolean            peerPreface;
        private       boolean            retired;
        private       boolean            disposed;
        private       boolean            goaway;
        private       boolean            inputEnded;

        private Connection(Route route, URI origin) {
            this.route = route;
            this.origin = origin;
            this.handshakeReady = route.ssl == null;
        }

        private void connect() {
            try {
                this.connecting = Http2ClientTransport.this.netManager.connectAsync(this.route.address, this::configure, TcpProvider.newConfig());
                this.connecting.onCompleted(connected -> {
                    NetChannel opened = connected.getResult();
                    if (!post(() -> Http2ClientTransport.this.connected(this, opened))) {
                        opened.closeNow();
                    }
                }).onFailed(failed -> {
                    Throwable failure = failed.getCause();
                    post(() -> closeConnection(this, failure, false));
                }).onCancel(cancelled -> post(() -> closeConnection(this, new IOException("HTTP connection cancelled"), false)));
            } catch (Throwable failure) {
                closeConnection(this, failure, false);
            }
        }

        private void configure(ProtoBuildContext build) {
            if (this.route.ssl == null) {
                this.configureHttp2(build);
            } else {
                ProtoHelper.standard().nextDuplex("ssl", this.tls()).nextRouteAsStatic("alpn", new Http2OverTlsRoute(), branches -> {
                    branches.branchByInitializer(HttpRouteKey.BRANCH_H1, branch -> {
                        branch.addLast("http-codec", new HttpClientDuplex(false));
                        branch.addLastDecoder("http-aggregator", this.http1Upload.responseAggregator(this.route.maxContentLength));
                    });
                    branches.branchByInitializer(HttpRouteKey.BRANCH_H2, this::configureHttp2);
                }).config(build);
            }
            build.addLast("http-exchange", this, RequestBatch.ENCODER);
        }

        private void configureHttp2(ProtoBuildContext build) {
            ProtoHelper.standard().nextDuplex("h2-frame", new Http2FrameDuplex(false)).nextDuplex("h2-message", this.http2()).nextPartition("h2-stream", new Http2ObjectPartitionSelector(), partition -> {
                Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
                partition.policy(policy).byDefault(control -> control.addLast("h2-lifecycle", new Http2ObjectStreamManager(partition.control(), policy))).byInitializer(stream -> stream.addLast("http-aggregate", this.aggregator()));
            }).config(build);
        }

        private Http2ObjectDuplex http2() {
            return new Http2ObjectDuplex(false) {
                private boolean receivedPreface;

                @Override
                public ProtoStatus onMessage(ProtoContext ctx, boolean inbound, ProtoRcvQueue<Http2Frame> rcvUp, ProtoSndQueue<HttpObject> rcvDown, ProtoRcvQueue<HttpObject> sndUp, ProtoSndQueue<Http2Frame> sndDown) throws Throwable {
                    boolean firstFrame = inbound && !this.receivedPreface && rcvUp.hasMore();
                    ProtoStatus status = super.onMessage(ctx, inbound, rcvUp, rcvDown, sndUp, sndDown);
                    if (firstFrame && status != ProtoStatus.Abort) {
                        // The frame decoder only admits non-ACK SETTINGS as the first peer frame.
                        this.receivedPreface = true;
                        post(() -> peerSettings(Connection.this));
                    }
                    return status;
                }
            };
        }

        private HttpClientDuplexAggregator aggregator() {
            return new HttpClientDuplexAggregator(this.route.maxContentLength) {
                @Override
                public ProtoStatus onError(ProtoContext ctx, boolean inbound, Throwable failure, ProtoExceptionHolder holder) throws Throwable {
                    ProtoStatus status = super.onError(ctx, inbound, failure, holder);
                    if (failure instanceof HttpContentTooLargeException || failure instanceof HttpProtocolStateException) {
                        PartitionKey key = PartitionKey.findKey(ctx);
                        if (key != null && !PartitionKey.defaultKey().equals(key)) {
                            long id = Long.parseLong(key.getKey());
                            if (post(() -> Connection.this.failStream(id, failure))) {
                                holder.clear();
                                return ProtoStatus.Next;
                            }
                        }
                    }
                    return status;
                }
            };
        }

        private SslDuplex tls() {
            return new SslDuplex(this.route.ssl) {
                @Override
                public boolean onEvent(ProtoContext ctx, SoEvent event, boolean inbound) throws Throwable {
                    boolean forward = super.onEvent(ctx, event, inbound);
                    if (inbound && event.getData() instanceof SslHandshakeEvent handshake && handshake.isInitial() && handshake.isComplete()) {
                        String negotiated = handshake.context().getApplicationProtocol();
                        post(() -> {
                            Connection.this.alpn = negotiated;
                            Connection.this.handshakeReady = true;
                            activate(Connection.this);
                        });
                    }
                    return forward;
                }

                @Override
                public ProtoStatus onError(ProtoContext ctx, boolean inbound, Throwable failure, ProtoExceptionHolder holder) throws Throwable {
                    post(() -> closeConnection(Connection.this, failure, false));
                    return super.onError(ctx, inbound, failure, holder);
                }
            };
        }

        @Override
        public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
            while (src.hasMore()) {
                HttpObject message = src.takeMessage();
                if (message instanceof FullHttpResponse response && post(() -> received(this, response))) {
                    continue;
                }
                message.release();
            }
            if (this.inputEnded) {
                this.inputEnded = false;
                post(() -> closeConnection(this, new IOException("channel input closed before response completed"), true));
            }
            return ProtoStatus.Next;
        }

        private boolean allowsPushedOrigin(ProtoContext ctx, Http2PushPromiseEvent push) {
            String scheme = push.headers().getString(HttpHeaderNames.PSEUDO_SCHEME);
            String authority = push.headers().getString(HttpHeaderNames.PSEUDO_AUTHORITY);
            if (!StringUtils.equalsIgnoreCase(this.origin.getScheme(), scheme)) {
                return false;
            }
            try {
                HttpUriUtils.validateAuthority(authority, true, false);
                URI promised = URI.create(scheme + "://" + authority);
                String host = promised.getHost();
                if (host == null || !(ctx.getChannel().getRemoteAddr() instanceof InetSocketAddress remote) || remote.isUnresolved() || !this.route.address.getAddress().equals(remote.getAddress())) {
                    return false;
                }
                if (!samePushHost(host, this.origin.getHost()) && !samePushHost(host, remote.getAddress().getHostAddress())) {
                    return false;
                }
                if (StringUtils.equalsIgnoreCase("http", scheme)) {
                    int port = promised.getPort() < 0 ? 80 : promised.getPort();
                    return port == remote.getPort();
                }
                SslContext tls = ctx.context(SslContext.class);
                if (tls == null || !tls.isReady()) {
                    return false;
                }
                var certificates = tls.getPeerCertificates();
                return certificates.length > 0 && certificates[0] instanceof X509Certificate certificate && JsseUtils.matchesCertificateIdentity(certificate, host);
            } catch (IOException | CertificateParsingException | IllegalArgumentException e) {
                return false;
            }
        }

        private boolean samePushHost(String first, String second) throws IOException {
            if (first.indexOf(':') >= 0 && second.indexOf(':') >= 0) {
                // Both values are URI-validated IPv6 literals or the connected numeric address.
                return InetAddress.getByName(first).equals(InetAddress.getByName(second));
            }
            String firstHost = first.endsWith(".") ? first.substring(0, first.length() - 1) : first;
            String secondHost = second.endsWith(".") ? second.substring(0, second.length() - 1) : second;
            return StringUtils.equalsIgnoreCase(firstHost, secondHost);
        }

        @Override
        public boolean onEvent(ProtoContext ctx, SoEvent event) throws Throwable {
            Object data = event.getData();
            if (data instanceof SoInputCloseEvent) {
                // This invocation can still carry an EOF-delimited response in its message queue.
                this.inputEnded = true;
                return true;
            }
            if (data instanceof AbstractHttp2Event http2) {
                try {
                    if (http2 instanceof Http2PushPromiseEvent push && !this.allowsPushedOrigin(ctx, push)) {
                        ctx.fireEventSnd(Http2ResetEvent.class, new Http2ResetEvent(push.promisedStreamId(), Http2ErrorCode.PROTOCOL_ERROR));
                    } else if (http2 instanceof Http2ResetEvent resetEvent) {
                        long id = resetEvent.streamId();
                        long code = resetEvent.errorCode();
                        boolean responseComplete = resetEvent.isResponseComplete();
                        post(() -> reset(this, id, code, responseComplete));
                    } else if (http2 instanceof Http2GoawayEvent goawayEvent) {
                        if (goawayEvent.isRemote()) {
                            long lastAcceptedId = goawayEvent.lastAcceptedId();
                            post(() -> goaway(this, lastAcceptedId));
                        } else {
                            post(() -> {
                                retire(this);
                                recycleIfEmpty(this);
                            });
                        }
                    } else if (http2 instanceof Http2StreamCloseEvent streamClose && !streamClose.inbound()) {
                        long id = streamClose.streamId();
                        post(() -> {
                            Call<?> call = this.streams.get(id);
                            if (call != null && !call.outputEnded) {
                                call.outputEnded = true;
                                notifyWritten(this, call);
                            }
                        });
                    }
                } finally {
                    http2.release();
                }
                return false;
            }
            return true;
        }

        @Override
        public ProtoStatus onError(ProtoContext ctx, Throwable failure, ProtoExceptionHolder holder) {
            if (failure instanceof HttpProtocolStreamException stream) {
                long id = stream.getStreamId();
                post(() -> this.failStream(id, failure));
            } else {
                post(() -> closeConnection(this, failure, false));
            }
            return ProtoStatus.Next;
        }

        private void failStream(long id, Throwable failure) {
            Call<?> call = this.streams.get(id);
            if (call != null) {
                failCall(this, call, failure);
            }
        }
    }
}
