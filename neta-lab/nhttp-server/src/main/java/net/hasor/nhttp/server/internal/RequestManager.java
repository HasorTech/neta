/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.internal;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.codec.http.FullHttpRequest;
import net.hasor.neta.codec.http.HttpVersion;
import net.hasor.nhttp.server.ServerConfig;
import net.hasor.nhttp.server.connector.BodyChannel;
import net.hasor.nhttp.server.connector.ResponseSink;

/**
 * Manages the lifecycle of in-flight HTTP requests: enforces concurrency limits, dispatches
 * work to the worker thread pool, and supports graceful shutdown.
 *
 * <h3>Concurrency gate</h3>
 * <p>When {@link ServerConfig#getMaxConcurrentRequests()} is greater than zero, {@link #tryDispatch}
 * uses a CAS loop to atomically claim one slot before submitting to the executor. If no slot is
 * available it returns {@code false} immediately; the caller supplies a rejection response through
 * {@link #reject} so that it cannot overtake earlier HTTP/1 responses.</p>
 *
 * <h3>Worker executor</h3>
 * <p>If {@link ServerConfig#getExecutor()} is non-null, that executor is used and is <em>not</em>
 * shut down by {@link #shutdown} (ownership stays with the caller). Otherwise a private
 * cached-thread-pool is created and shut down on {@link #shutdown}.</p>
 * <p>HTTP/1 requests are admitted in connection order, but only the head request is submitted
 * to a worker. Asynchronous completion holds that position until cleanup finishes. Waiting
 * requests count against the same admission limit without occupying worker threads.
 * HTTP/2 streams and different connections remain independently dispatchable.</p>
 *
 * <h3>Body-channel cleanup</h3>
 * <p>After the {@link RequestHandler} returns (normally or with an exception), the request's
 * {@link InternalBodyChannel} is always closed to release any unconsumed {@code HttpContent}
 * buffers back to the pool.</p>
 *
 * @author 赵永春 (zyc@hasor.net)
 */
public class RequestManager {
    private static final Logger logger = Logger.getLogger(RequestManager.class);

    // -------------------------------------------------------------------------
    // RequestHandler callback
    // -------------------------------------------------------------------------

    /**
     * Performs the full request-handling work on a worker thread.
     * Implementations must not throw checked exceptions; any uncaught exception is logged and
     * the request's body channel is always closed after this method returns.
     */
    @FunctionalInterface
    public interface RequestHandler {
        void handle(RequestContext ctx);
    }

    // -------------------------------------------------------------------------
    // Fields
    // -------------------------------------------------------------------------

    private final int                                         maxConcurrentRequests;
    private final ExecutorService                             executor;
    private final boolean                                     ownsExecutor;
    private final ExecutorService                             timeoutFallback     = new ThreadPoolExecutor(0, 2, 30L, TimeUnit.SECONDS, new SynchronousQueue<>(), r -> {
        Thread thread = new Thread(r, "Neta-HTTP-Timeout");
        thread.setDaemon(true);
        return thread;
    });
    private final RequestHandler                              handler;
    private final AtomicInteger                               activeCount         = new AtomicInteger(0);
    private final Map<NetChannel, ArrayDeque<RequestContext>> requestsByChannel   = new HashMap<>();
    // One terminal response per rejected HTTP/1 connection; null means already submitted.
    private final Map<NetChannel, Runnable>                   rejectedConnections = new HashMap<>();
    // Guarded by requestsByChannel; executor ownership does not govern request admission.
    private       boolean                                     shuttingDown;
    private       Set<NetChannel>                             drainingHttp2;
    private       boolean                                     forcedShutdown;

    // -------------------------------------------------------------------------
    // Constructor
    // -------------------------------------------------------------------------

    /**
     * Creates a new {@code RequestManager}.
     *
     * @param config  server configuration (reads {@code maxConcurrentRequests} and {@code executor})
     * @param handler callback that does the actual request processing on the worker thread
     */
    public RequestManager(ServerConfig config, RequestHandler handler) {
        this.maxConcurrentRequests = config.getMaxConcurrentRequests();
        this.handler = handler;

        ExecutorService provided = config.getExecutor();
        if (provided != null) {
            this.executor = provided;
            this.ownsExecutor = false;
        } else {
            this.executor = Executors.newCachedThreadPool(r -> {
                Thread t = new Thread(r, "Neta-HTTP-Worker");
                t.setDaemon(true);
                return t;
            });
            this.ownsExecutor = true;
        }
    }

    // -------------------------------------------------------------------------
    // Dispatch
    // -------------------------------------------------------------------------

    /**
     * Attempts to dispatch the request to the worker pool.
     *
     * <p>Uses a CAS loop to atomically claim a concurrency slot when a limit is configured,
     * avoiding the TOCTOU race of a separate check-then-increment.</p>
     *
     * @param ctx the request context to process
     * @return {@code true} if the request was successfully queued;
     *         {@code false} if the {@code maxConcurrentRequests} limit was reached or the
     *         executor rejected the task (e.g. server is shutting down) — the caller must
     *         call {@link #reject} to order the rejection and release held resources
     */
    public boolean tryDispatch(RequestContext ctx) {
        // --- Claim a concurrency slot (CAS loop to avoid TOCTOU) ---
        if (this.maxConcurrentRequests > 0) {
            int current;
            do {
                current = this.activeCount.get();
                if (current >= this.maxConcurrentRequests) {
                    return false; // The caller orders its response through reject().
                }
            } while (!this.activeCount.compareAndSet(current, current + 1));
        } else {
            this.activeCount.incrementAndGet();
        }

        boolean first = true;
        boolean registerClose = false;
        synchronized (this.requestsByChannel) {
            ctx.ordered = ctx.httpRequest.protocolVersion().majorVersion() < 2;
            boolean outsideDrain = this.drainingHttp2 != null && (!HttpVersion.HTTP_2_0.equals(ctx.httpRequest.protocolVersion()) || !this.drainingHttp2.contains(ctx.channel));
            boolean serverUnavailable = this.shuttingDown || outsideDrain;
            if (serverUnavailable || ctx.channel.isClose() || (ctx.ordered && this.rejectedConnections.containsKey(ctx.channel))) {
                releaseActiveRequests(1);
                return false;
            }

            ArrayDeque<RequestContext> queue = this.requestsByChannel.get(ctx.channel);
            if (queue == null) {
                queue = new ArrayDeque<>();
                this.requestsByChannel.put(ctx.channel, queue);
                registerClose = true;
            }
            first = !ctx.ordered || queue.isEmpty();
            queue.addLast(ctx);
        }

        if (registerClose) {
            NetChannel channel = ctx.channel;
            channel.onClose(ignored -> cancelRequests(channel));
        }
        if (!first) {
            return true;
        }

        try {
            this.executor.execute(() -> runRequest(ctx));
            return true;
        } catch (Throwable t) {
            boolean queued = false;
            synchronized (this.requestsByChannel) {
                if (ctx.completed) {
                    return true; // Closure already consumed and released this accepted request.
                }

                ctx.completed = true;
                releaseActiveRequests(1);
                ArrayDeque<RequestContext> queue = this.requestsByChannel.get(ctx.channel);
                if (queue != null) {
                    queue.remove(ctx);
                    queued = ctx.ordered && !queue.isEmpty();
                }
            }
            if (queued) {
                cancelRequests(ctx.channel);
                ctx.channel.close();
            }
            logger.warn("Executor rejected task for channel " + ctx.channel.getChannelId(), t);
            return false;
        }
    }

    /**
     * Releases a request that was not admitted and submits its rejection without consuming
     * a worker slot. HTTP/1 keeps only the first rejection, after all accepted responses;
     * further requests on that connection are discarded. HTTP/2 streams reject independently.
     * The callback must capture response metadata, not retain the released request or body.
     */
    public void reject(RequestContext ctx, Runnable response) {
        boolean send = ctx.httpRequest.protocolVersion().majorVersion() >= 2;
        boolean registerClose = false;
        if (!send) {
            synchronized (this.requestsByChannel) {
                if (!ctx.channel.isClose() && !this.rejectedConnections.containsKey(ctx.channel)) {
                    ArrayDeque<RequestContext> queue = this.requestsByChannel.get(ctx.channel);
                    if (queue == null) {
                        queue = new ArrayDeque<>();
                        this.requestsByChannel.put(ctx.channel, queue);
                        registerClose = true;
                    }
                    send = queue.isEmpty();
                    this.rejectedConnections.put(ctx.channel, send ? null : response);
                }
            }
        }
        closeRequestBody(ctx);
        releaseUnstartedMetadata(ctx);
        if (registerClose) {
            NetChannel channel = ctx.channel;
            channel.onClose(ignored -> cancelRequests(channel));
        }
        if (send) {
            sendRejection(ctx.channel, response);
        }
    }

    private void sendRejection(NetChannel channel, Runnable response) {
        if (!channel.isClose()) {
            try {
                response.run();
            } catch (Throwable t) {
                logger.warn("Failed to reject HTTP request", t);
                channel.close();
            }
        }
    }

    /** Orders the automatic 100 response without occupying another request or worker slot. */
    public void continueResponse(NetChannel channel, HttpVersion version, BodyChannel body, Runnable response) {
        if (version.majorVersion() >= 2) {
            if (!(body instanceof InternalBodyChannel) || !((InternalBodyChannel) body).isClosed()) {
                sendContinueResponse(channel, response);
            }
            return;
        }

        boolean send = false;
        synchronized (this.requestsByChannel) {
            ArrayDeque<RequestContext> queue = this.requestsByChannel.get(channel);
            if (queue == null || channel.isClose()) {
                return;
            }

            for (RequestContext request : queue) {
                if (request.bodyChannel != body) {
                    continue;
                }
                if (request.completed || request.rejected || request.continueScheduled) {
                    return;
                }

                request.continueScheduled = true;
                send = queue.peekFirst() == request;
                if (!send) {
                    request.continueResponse = response;
                }
                break;
            }
        }
        if (send) {
            sendContinueResponse(channel, response);
        }
    }

    private boolean sendContinueResponse(NetChannel channel, Runnable response) {
        if (channel.isClose()) {
            return false;
        }
        try {
            response.run();
            return !channel.isClose();
        } catch (Throwable failure) {
            logger.warn("Failed to send HTTP 100 response", failure);
            channel.closeNow();
            return false;
        }
    }

    /** Orders a connector rejection without transferring the still-running worker's resources. */
    public void rejectResponse(NetChannel channel, HttpVersion version, BodyChannel body, Runnable response) {
        if (version.majorVersion() >= 2) {
            sendRejection(channel, response);
            return;
        }

        boolean send = false;
        boolean registerClose = false;
        List<RequestContext> discarded = new ArrayList<>();
        synchronized (this.requestsByChannel) {
            if (channel.isClose()) {
                return;
            }

            ArrayDeque<RequestContext> queue = this.requestsByChannel.get(channel);
            if (queue == null) {
                queue = new ArrayDeque<>();
                this.requestsByChannel.put(channel, queue);
                registerClose = true;
            }
            RequestContext target = null;
            if (body != null) {
                for (RequestContext request : queue) {
                    if (request.bodyChannel == body) {
                        target = request;
                        break;
                    }
                }
            }
            if (target != null) {
                if (target.rejected) {
                    return;
                }

                target.rejected = true;
                target.continueResponse = null;
                send = queue.peekFirst() == target;
                if (!send) {
                    target.rejectionResponse = response;
                }
                this.rejectedConnections.put(channel, null);

                // A failed earlier response supersedes later terminal responses and queued work.
                boolean following = false;
                for (Iterator<RequestContext> it = queue.iterator(); it.hasNext(); ) {
                    RequestContext request = it.next();
                    if (following) {
                        it.remove();
                        request.rejectionResponse = null;
                        request.continueResponse = null;
                        if (!request.completed) {
                            request.completed = true;
                            discarded.add(request);
                        }
                    }
                    following |= request == target;
                }
            } else {
                if (this.rejectedConnections.containsKey(channel)) {
                    return;
                }

                send = queue.isEmpty();
                this.rejectedConnections.put(channel, send ? null : response);
            }
        }
        if (registerClose) {
            channel.onClose(ignored -> cancelRequests(channel));
        }
        try {
            for (RequestContext request : discarded) {
                closeRequestBody(request);
                releaseUnstartedMetadata(request);
            }
        } finally {
            releaseActiveRequests(discarded.size());
        }
        if (send) {
            sendRejection(channel, response);
        }
    }

    private void runRequest(RequestContext ctx) {
        boolean rejected;
        Runnable rejection;
        Runnable continuation;
        synchronized (this.requestsByChannel) {
            if (ctx.completed) {
                return;
            }

            ctx.workerStarted = true;
            rejected = ctx.rejected;
            rejection = ctx.rejectionResponse;
            ctx.rejectionResponse = null;
            continuation = ctx.continueResponse;
            ctx.continueResponse = null;
        }
        try {
            if (rejected) {
                if (rejection != null) {
                    sendRejection(ctx.channel, rejection);
                }
                releaseUnstartedMetadata(ctx);
            } else {
                if (continuation != null && !sendContinueResponse(ctx.channel, continuation)) {
                    releaseUnstartedMetadata(ctx);
                    return;
                }
                this.handler.handle(ctx);
            }
        } catch (Throwable t) {
            logger.warn("Unhandled exception in RequestHandler [" + ctx.channel.getChannelId() + "]", t);
        } finally {
            boolean asyncPending;
            synchronized (this.requestsByChannel) {
                ctx.workerFinished = true;
                ctx.completionRequested |= !ctx.asyncStarted;
                asyncPending = ctx.pendingAsync != null || hasPendingCancellation(ctx);
            }
            if (asyncPending) {
                runPendingAsync(ctx);
            } else {
                finishRequest(ctx);
            }
        }
    }

    private void finishRequest(RequestContext ctx) {
        RequestContext next = null;
        Runnable rejection = null;
        synchronized (this.requestsByChannel) {
            if (ctx.completed || !ctx.workerFinished || !ctx.completionRequested) {
                return;
            }

            ctx.completed = true;
            clearPendingTimeout(ctx);
            ArrayDeque<RequestContext> queue = this.requestsByChannel.get(ctx.channel);
            if (queue != null) {
                if (ctx.ordered && queue.peekFirst() == ctx) {
                    queue.removeFirst();
                    next = queue.peekFirst();
                    if (next == null) {
                        rejection = this.rejectedConnections.get(ctx.channel);
                        if (rejection != null) {
                            this.rejectedConnections.put(ctx.channel, null);
                        }
                    }
                } else {
                    queue.remove(ctx);
                }
            }
        }

        // Resume callbacks and dispatch the successor after releasing the scheduling monitor.
        try {
            closeRequestBody(ctx);
            runPendingAsync(ctx);
            if (rejection != null) {
                sendRejection(ctx.channel, rejection);
            }
            if (next != null) {
                RequestContext following = next;
                try {
                    this.executor.execute(() -> runRequest(following));
                } catch (Throwable t) {
                    logger.warn("Executor rejected queued HTTP/1 request", t);
                    cancelRequests(ctx.channel);
                    ctx.channel.close();
                }
            }
        } finally {
            releaseActiveRequests(1);
        }
    }

    private void cancelRequests(NetChannel channel) {
        List<RequestContext> pending;
        synchronized (this.requestsByChannel) {
            this.rejectedConnections.remove(channel);
            ArrayDeque<RequestContext> queue = this.requestsByChannel.remove(channel);
            if (queue == null) {
                return;
            }

            pending = new ArrayList<>(queue);
        }
        for (RequestContext ctx : pending) {
            cancelRequest(ctx);
        }
    }

    /** Cancels one exchange without closing other requests on its connection. */
    public void cancelResponse(NetChannel channel, ResponseSink responseSink) {
        RequestContext cancelled = null;
        synchronized (this.requestsByChannel) {
            ArrayDeque<RequestContext> queue = this.requestsByChannel.get(channel);
            if (queue != null) {
                for (RequestContext ctx : queue) {
                    if (ctx.responseSink == responseSink) {
                        cancelled = ctx;
                        break;
                    }
                }
            }
        }
        if (cancelled != null) {
            cancelRequest(cancelled);
        }
    }

    private void cancelRequest(RequestContext ctx) {
        boolean unstarted;
        boolean idle;
        boolean async;
        synchronized (this.requestsByChannel) {
            if (ctx.completed || ctx.cancellationCause != null) {
                return;
            }

            ctx.cancellationCause = new CancellationException("HTTP exchange was cancelled");
            clearPendingTimeout(ctx);
            ctx.rejectionResponse = null;
            ctx.continueResponse = null;
            async = ctx.asyncContext != null;
            if (async) {
                // This only records cancellation; user notifications run under request ownership.
                ctx.asyncContext.cancel(ctx.cancellationCause);
            } else {
                ctx.completionRequested = true;
            }
            unstarted = !ctx.workerStarted;
            idle = ctx.workerFinished;
            if (unstarted) {
                ctx.completed = true;
                ctx.workerFinished = true;
                ArrayDeque<RequestContext> queue = this.requestsByChannel.get(ctx.channel);
                if (queue != null) {
                    queue.remove(ctx);
                }
            }
        }
        try {
            closeRequestBody(ctx);
        } finally {
            if (unstarted) {
                try {
                    releaseUnstartedMetadata(ctx);
                } finally {
                    releaseActiveRequests(1);
                }
            } else if (idle) {
                if (async) {
                    try {
                        this.executor.execute(() -> runPendingAsync(ctx));
                    } catch (Throwable failure) {
                        if (!(failure instanceof RejectedExecutionException)) {
                            logger.warn("Executor failed to submit HTTP cancellation", failure);
                        }
                        // The executor may have accepted the task; request ownership prevents duplicate delivery.
                        runPendingAsync(ctx);
                    }
                } else {
                    runPendingAsync(ctx);
                }
            }
        }
    }

    private void releaseActiveRequests(int count) {
        if (count == 0) {
            return;
        }
        synchronized (this.requestsByChannel) {
            this.activeCount.addAndGet(-count);
            this.requestsByChannel.notifyAll();
        }
    }

    private void cancelUnstartedRequests() {
        List<RequestContext> cancelled = new ArrayList<>();
        List<RequestContext> asyncPending = new ArrayList<>();
        synchronized (this.requestsByChannel) {
            this.forcedShutdown = true;
            for (ArrayDeque<RequestContext> queue : this.requestsByChannel.values()) {
                for (Iterator<RequestContext> it = queue.iterator(); it.hasNext(); ) {
                    RequestContext ctx = it.next();
                    clearPendingTimeout(ctx);
                    if (!ctx.workerStarted && !ctx.completed) {
                        it.remove();
                        ctx.completed = true;
                        ctx.rejectionResponse = null;
                        ctx.continueResponse = null;
                        cancelled.add(ctx);
                    } else if (ctx.pendingAsync != null) {
                        asyncPending.add(ctx);
                    }
                }
            }
        }
        try {
            for (RequestContext ctx : cancelled) {
                closeRequestBody(ctx);
                releaseUnstartedMetadata(ctx);
            }
        } finally {
            releaseActiveRequests(cancelled.size());
        }
        for (RequestContext ctx : asyncPending) {
            runPendingAsync(ctx);
        }
    }

    private static void closeRequestBody(RequestContext ctx) {
        // Cleanup failures must not prevent another request's scheduling or terminal notification.
        try {
            ctx.bodyChannel.close();
        } catch (Throwable failure) {
            logger.warn("Failed to close HTTP request body", failure);
        }
    }

    private static void releaseUnstartedMetadata(RequestContext ctx) {
        // Full requests are owned by the body channel; staged metadata has no worker now.
        if (!(ctx.httpRequest instanceof FullHttpRequest)) {
            try {
                ctx.httpRequest.release();
            } catch (Throwable failure) {
                logger.warn("Failed to release unstarted HTTP request line", failure);
            }
            if (ctx.httpHeaders != ctx.httpRequest) {
                try {
                    ctx.httpHeaders.release();
                } catch (Throwable failure) {
                    logger.warn("Failed to release unstarted HTTP request headers", failure);
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Async support
    // -------------------------------------------------------------------------

    /** Registers the async owner, including cancellation received during the initial callback. */
    public void startAsync(RequestContext ctx, InternalAsyncContext owner) {
        synchronized (this.requestsByChannel) {
            ctx.asyncStarted = true;
            ctx.asyncContext = owner;
            if (ctx.cancellationCause != null) {
                ctx.completionRequested = false;
                owner.cancel(ctx.cancellationCause);
            }
        }
    }

    private static boolean hasPendingCancellation(RequestContext ctx) {
        return ctx.cancellationCause != null && ctx.asyncContext != null && !ctx.asyncCancellationDelivered;
    }

    /**
     * Releases the concurrency slot held by an async request.
     *
     * <p>Called by {@link InternalAsyncContext#complete()} when async processing finishes
     * outside the normal synchronous handler flow.  Also closes the body channel to release
     * any unconsumed {@code HttpContent} buffers.</p>
     *
     * @param ctx the request context whose slot should be released
     */
    public void releaseSlot(RequestContext ctx) {
        synchronized (this.requestsByChannel) {
            ctx.completionRequested = true;
            clearPendingTimeout(ctx);
        }
        finishRequest(ctx);
    }

    /** Schedules at most one timeout notification per request, without invoking application code. */
    public void checkAsyncTimeouts() {
        List<TimeoutTask> ready = new ArrayList<>();
        synchronized (this.requestsByChannel) {
            if (this.forcedShutdown) {
                return;
            }
            for (ArrayDeque<RequestContext> requests : this.requestsByChannel.values()) {
                for (RequestContext ctx : requests) {
                    boolean requestStopping = ctx.completed || ctx.completionRequested || ctx.cancellationCause != null;
                    if (requestStopping || ctx.asyncContext == null) {
                        continue;
                    }

                    if (ctx.pendingTimeout == null) {
                        long generation = ctx.asyncContext.expiredTimeoutGeneration();
                        if (generation == 0) {
                            continue;
                        }

                        ctx.pendingTimeout = new TimeoutTask(this, ctx, generation);
                    }
                    if (!ctx.pendingTimeout.submitted && ctx.workerFinished) {
                        ctx.pendingTimeout.submitted = true;
                        ready.add(ctx.pendingTimeout);
                    }
                }
            }
        }

        for (TimeoutTask task : ready)
            submitTimeout(task);
    }

    private void submitTimeout(TimeoutTask task) {
        boolean primary;
        synchronized (this.requestsByChannel) {
            if (task.context == null) {
                return;
            }

            primary = !task.primarySubmitted;
            task.primarySubmitted = true;
        }

        if (!primary) {
            submitTimeoutFallback(task);
            return;
        }

        task.submittingThread = Thread.currentThread();
        try {
            this.executor.execute(task);
        } catch (Throwable failure) {
            submitTimeoutFallback(task);
        } finally {
            task.submittingThread = null;
        }
    }

    private void submitTimeoutFallback(TimeoutTask task) {
        synchronized (this.requestsByChannel) {
            if (task.context == null) {
                return;
            }
        }
        try {
            // No waiting queue: saturation retains only the request's slot for the next scan.
            this.timeoutFallback.execute(task);
        } catch (Throwable failure) {
            synchronized (this.requestsByChannel) {
                task.submitted = false;
            }
            if (!(failure instanceof RejectedExecutionException)) {
                logger.warn("Timeout fallback submission failed", failure);
            }
        }
    }

    private static void clearPendingTimeout(RequestContext ctx) {
        if (ctx.pendingTimeout != null) {
            ctx.pendingTimeout.context = null;
            ctx.pendingTimeout.manager = null;
            ctx.pendingTimeout = null;
        }
    }

    private void runTimeout(TimeoutTask task) {
        RequestContext ctx;
        synchronized (this.requestsByChannel) {
            ctx = task.context;
            if (ctx == null || ctx.pendingTimeout != task) {
                return;
            }
            if (!ctx.workerFinished) {
                task.submitted = false;
                return;
            }
            boolean requestStopping = ctx.completed || ctx.completionRequested || ctx.cancellationCause != null;
            if (requestStopping || this.forcedShutdown || ctx.channel.isClose()) {
                clearPendingTimeout(ctx);
                return;
            }

            ctx.workerFinished = false;
        }
        try {
            ctx.asyncContext.notifyTimeout(task.generation);
        } catch (Throwable failure) {
            logger.warn("Async timeout notification failed", failure);
        } finally {
            synchronized (this.requestsByChannel) {
                if (ctx.pendingTimeout == task) {
                    clearPendingTimeout(ctx);
                }
                ctx.workerFinished = true;
            }
            runPendingAsync(ctx);
        }
    }

    static final class TimeoutTask implements Runnable {
        private volatile RequestManager manager;
        private          RequestContext context;
        private final    long           generation;
        private volatile Thread         submittingThread;
        private          boolean        primarySubmitted;
        private          boolean        submitted;

        private TimeoutTask(RequestManager manager, RequestContext context, long generation) {
            this.manager = manager;
            this.context = context;
            this.generation = generation;
        }

        @Override
        public void run() {
            RequestManager owner = this.manager;
            if (owner == null) {
                return;
            }

            if (Thread.currentThread() == this.submittingThread) {
                owner.submitTimeoutFallback(this);
            } else {
                owner.runTimeout(this);
            }
        }
    }

    /**
     * Schedules an async callback under its existing request's concurrency slot.
     *
     * <p>Used for async re-dispatch ({@link net.hasor.nhttp.server.AsyncContext#dispatch})
     * where the slot was already claimed by the original request and must not be double-counted.</p>
     *
     * <p>The current request callback, if any, retains ownership until it returns. Pending
     * work is then drained on that worker without recursive callback entry. Otherwise a
     * worker is submitted. Rejection and cancellation are delivered to the supplied owner;
     * neither path starts a second callback while the first still owns the request.</p>
     *
     * @param ctx request that owns this callback
     * @param task callback to execute
     * @param failure request-owned rejection, cancellation and execution-failure handling
     */
    public void executeAsync(RequestContext ctx, Runnable task, Consumer<Throwable> failure) {
        boolean submit = false;
        boolean rejected;
        long sequence = 0;
        synchronized (this.requestsByChannel) {
            boolean requestStopping = ctx.completed || ctx.completionRequested || ctx.cancellationCause != null;
            rejected = requestStopping || this.forcedShutdown || ctx.channel.isClose();
            boolean workerCanReject = rejected && !ctx.completed && !ctx.workerFinished;
            if (workerCanReject && ctx.pendingAsync == null) {
                // Cleanup belongs after the active callback, even when admission already closed.
                rejected = false;
            }
            if (!rejected) {
                if (ctx.pendingAsync != null) {
                    throw new IllegalStateException("An async dispatch is already pending");
                }

                ctx.pendingAsync = task;
                ctx.pendingAsyncFailure = failure;
                sequence = ++ctx.asyncSequence;
                submit = ctx.workerFinished;
            }
        }
        if (rejected) {
            notifyAsyncFailure(failure, new RejectedExecutionException("Request no longer accepts async work"));
        } else if (submit) {
            try {
                this.executor.execute(() -> runPendingAsync(ctx));
            } catch (Throwable cause) {
                boolean owned;
                synchronized (this.requestsByChannel) {
                    // A worker can consume and requeue the same Runnable before submission fails.
                    owned = ctx.pendingAsync == task && ctx.asyncSequence == sequence;
                    if (owned) {
                        ctx.pendingAsync = null;
                        ctx.pendingAsyncFailure = null;
                    }
                }
                if (owned) {
                    notifyAsyncFailure(failure, cause);
                }
            }
        }
    }

    private void runPendingAsync(RequestContext ctx) {
        for (; ; ) {
            Runnable task;
            Consumer<Throwable> failure;
            boolean cancelled;
            InternalAsyncContext cancelledOwner;
            synchronized (this.requestsByChannel) {
                if (!ctx.workerFinished) {
                    return;
                }

                cancelledOwner = hasPendingCancellation(ctx) ? ctx.asyncContext : null;
                task = cancelledOwner == null ? ctx.pendingAsync : null;
                if (task == null && cancelledOwner == null) {
                    break;
                }

                if (cancelledOwner != null) {
                    ctx.asyncCancellationDelivered = true;
                }
                failure = ctx.pendingAsyncFailure;
                ctx.pendingAsync = null;
                ctx.pendingAsyncFailure = null;
                boolean requestStopping = ctx.completed || ctx.completionRequested || ctx.cancellationCause != null;
                cancelled = requestStopping || this.forcedShutdown || ctx.channel.isClose();
                ctx.workerFinished = false;
            }
            try {
                if (cancelledOwner != null) {
                    cancelledOwner.onCancellation();
                } else if (cancelled) {
                    notifyAsyncFailure(failure, new RejectedExecutionException("Async dispatch was cancelled"));
                } else {
                    try {
                        task.run();
                    } catch (Throwable cause) {
                        notifyAsyncFailure(failure, cause);
                    }
                }
            } finally {
                synchronized (this.requestsByChannel) {
                    ctx.workerFinished = true;
                }
            }
        }
        finishRequest(ctx);
    }

    private void notifyAsyncFailure(Consumer<Throwable> handler, Throwable cause) {
        try {
            handler.accept(cause);
        } catch (Throwable failure) {
            logger.warn("Async failure handler failed", failure);
        }
    }

    // -------------------------------------------------------------------------
    // Metrics
    // -------------------------------------------------------------------------

    /** Returns the number of requests that are currently being processed by the worker pool. */
    public int getActiveCount() {
        return this.activeCount.get();
    }

    // -------------------------------------------------------------------------
    // Shutdown
    // -------------------------------------------------------------------------

    /** Keeps dispatch available for streams accepted by the draining HTTP/2 codecs. */
    public void stopAcceptingExcept(Set<NetChannel> http2Connections) {
        synchronized (this.requestsByChannel) {
            this.drainingHttp2 = Set.copyOf(http2Connections);
        }
    }

    /**
     * Initiates a graceful shutdown.
     *
     * <p>Stops new request admission, then waits up to {@code timeoutMillis} for accepted
     * requests, including ordered successors and asynchronous completion. The executor
     * remains available for this work until requests have drained or the deadline expires.
     * At timeout/interruption, unstarted requests are cancelled and their resources released;
     * already-started handlers retain ownership until completion or connection closure.
     * Only an owned executor is then shut down (forcibly on timeout/interruption), with up
     * to three additional seconds for its workers to terminate. An externally provided
     * executor remains owned by the caller and is never shut down here.</p>
     *
     * @param timeoutMillis maximum time (ms) to wait for in-flight requests to finish
     */
    public void shutdown(long timeoutMillis) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(0L, timeoutMillis));
        this.shutdown(deadline, false);
    }

    /** Drains requests and owned workers within the server's shared shutdown deadline. */
    public void shutdownBefore(long deadlineNanos) {
        this.shutdown(deadlineNanos, true);
    }

    private void shutdown(long deadlineNanos, boolean sharedDeadline) {
        boolean drained = false;
        boolean interrupted = false;

        try {
            synchronized (this.requestsByChannel) {
                this.shuttingDown = true;
                this.drainingHttp2 = null;
                long remaining = deadlineNanos - System.nanoTime();
                while (this.activeCount.get() != 0 && remaining > 0) {
                    TimeUnit.NANOSECONDS.timedWait(this.requestsByChannel, remaining);
                    remaining = deadlineNanos - System.nanoTime();
                }
                drained = this.activeCount.get() == 0;
            }
        } catch (InterruptedException e) {
            interrupted = true;
        }

        if (!drained) {
            cancelUnstartedRequests();
        }
        if (drained) {
            this.timeoutFallback.shutdown();
        } else {
            this.timeoutFallback.shutdownNow();
        }

        if (this.ownsExecutor) {
            if (drained) {
                this.executor.shutdown();
            } else {
                this.executor.shutdownNow();
            }
            try {
                long remaining = sharedDeadline ? Math.max(0L, deadlineNanos - System.nanoTime()) : TimeUnit.SECONDS.toNanos(3);
                if (!this.executor.awaitTermination(remaining, TimeUnit.NANOSECONDS)) {
                    logger.warn("Worker pool did not terminate after shutdown");
                }
            } catch (InterruptedException e) {
                this.executor.shutdownNow();
                interrupted = true;
            }
        }
        if (!drained) {
            logger.warn("Requests did not drain before shutdown completed");
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
