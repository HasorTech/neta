/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.internal;
import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import net.hasor.cobble.logging.Logger;
import net.hasor.nhttp.server.AsyncContext;
import net.hasor.nhttp.server.AsyncListener;
import net.hasor.nhttp.server.ServletRequest;
import net.hasor.nhttp.server.ServletResponse;

/**
 * {@link AsyncContext} implementation used when a servlet calls
 * {@link StreamingServletRequest#startAsync()}.
 *
 * <h3>Lifecycle</h3>
 * <ol>
 *   <li>A servlet calls {@link StreamingServletRequest#startAsync()}, which creates this
 *       object and stores it on the request.  {@link net.hasor.nhttp.server.NetaHttpServer
 *       NetaHttpServer.handleRequest()} records async ownership and skips synchronous
 *       commit / cleanup, even when completion is requested before the servlet returns.</li>
 *   <li>The application calls {@link #complete()} from any thread.  This commits the
 *       response (if not already committed), notifies completion listeners while request
 *       resources remain owned, and then runs the container cleanup callback
 *       supplied at construction: decrement the {@link RequestManager} concurrency counter,
 *       update the {@link net.hasor.nhttp.server.container.ConnectionManager
 *       ConnectionManager}, fire the request-completed event, and handle HTTP keep-alive.</li>
 *   <li>Alternatively, the application calls {@link #dispatch(String)}, which re-submits the
 *       request to the container's worker pool under a different path.  After that re-dispatch
 *       the cleanup happens automatically unless the servlet starts another async cycle.
 *       Re-entry reinitializes this same context and notifies the previous listeners.</li>
 * </ol>
 *
 * <h3>Thread safety</h3>
 * <p>{@link #complete()} is idempotent and safe to call from any thread.
 * {@link #addListener} and {@link #setTimeout} are likewise safe from any thread.</p>
 *
 * @author 赵永春 (zyc@hasor.net)
 */
public class InternalAsyncContext implements AsyncContext {
    private static final Logger logger = Logger.getLogger(InternalAsyncContext.class);

    private final    StreamingServletRequest req;
    private final    InternalServletResponse resp;
    private final    long                    defaultTimeoutMillis;
    private volatile long                    timeoutMillis;
    private final    List<AsyncListener>     listeners       = new CopyOnWriteArrayList<>();
    // Guarded by this context; callbacks run outside the state monitor.
    private          boolean                 completed;
    private          boolean                 completionDelivered;
    private          boolean                 dispatched;
    private          boolean                 containerActive = true;
    private          boolean                 timeoutArmed;
    private          boolean                 notificationActive;
    private          boolean                 dispatchPending;
    private          String                  pendingDispatchPath;
    private          boolean                 errorNotified;
    private          long                    timeoutStartedNanos;
    private          long                    timeoutGeneration;
    private volatile Throwable               cancellationCause;

    /**
     * Post-complete callback: decrements the concurrency slot, updates the connection manager,
     * fires events, and handles keep-alive.  Called exactly once, after the response is committed.
     */
    private final Runnable cleanupCallback;

    /**
     * Re-dispatch callback: submits re-execution of the servlet chain at the given path to the
     * worker pool, with the same cleanup logic applied after the re-dispatch completes.
     * Accepts the target path as its argument.
     */
    private final Consumer<String>    dispatchCallback;
    private final Consumer<Throwable> failureCallback;

    /**
     * @param req                 the request that started async (held for {@link #getRequest()})
     * @param resp                the response (held for {@link #getResponse()} and commit)
     * @param defaultTimeoutMillis default timeout in ms (used when {@link #setTimeout} is -1)
     * @param cleanupCallback     runs once after response commit and completion listener notification
     * @param dispatchCallback    submits a re-dispatch to the given path on the worker pool
     * @param failureCallback     generates an error response or aborts committed output
     */
    public InternalAsyncContext(StreamingServletRequest req, InternalServletResponse resp, long defaultTimeoutMillis, Runnable cleanupCallback, Consumer<String> dispatchCallback, Consumer<Throwable> failureCallback) {
        this.req = req;
        this.resp = resp;

        this.defaultTimeoutMillis = defaultTimeoutMillis;
        this.timeoutMillis = defaultTimeoutMillis;

        this.cleanupCallback = cleanupCallback;
        this.dispatchCallback = dispatchCallback;
        this.failureCallback = failureCallback;
    }

    // =========================================================================
    // AsyncContext API
    // =========================================================================

    @Override
    public ServletRequest getRequest() {
        return this.req;
    }

    @Override
    public ServletResponse getResponse() {
        return this.resp;
    }

    @Override
    public void setTimeout(long timeoutMillis) {
        this.timeoutMillis = (timeoutMillis == -1L) ? this.defaultTimeoutMillis : timeoutMillis;
    }

    @Override
    public long getTimeout() {
        return this.timeoutMillis;
    }

    /**
     * Completes async processing: commits the response (if not yet committed) then runs
     * the container cleanup after active container callbacks have returned.
     * Idempotent: safe to call more than once.
     */
    @Override
    public void complete() {
        synchronized (this) {
            if (this.completed || this.cancellationCause != null) {
                return;
            }

            this.completed = true;
            this.timeoutArmed = false;
            this.dispatchPending = false;
            this.pendingDispatchPath = null;
            if (this.containerActive || this.notificationActive) {
                return;
            }

            this.completionDelivered = true;
        }

        deliverCompletion();
    }

    private void deliverCompletion() {
        try {
            // Committed streaming headers do not mean the terminal content has been sent.
            try {
                if (this.cancellationCause == null) {
                    this.resp.commit();
                }
            } catch (IOException e) {
                logger.warn("Error committing response in AsyncContext.complete()", e);
            }
        } finally {
            this.resp.release();
            try {
                fireOnComplete();
            } finally {
                runCleanup();
            }
        }
    }

    /**
     * Re-dispatches the request to the container at the current request URI.
     * The caller must not touch the request or response after this call returns.
     */
    @Override
    public void dispatch() {
        dispatch(this.req.getRequestPath());
    }

    /**
     * Re-dispatches the request to the container at the specified path.
     * The caller must not touch the request or response after this call returns.
     *
     * @param path target path (relative to context root)
     */
    @Override
    public void dispatch(String path) {
        synchronized (this) {
            if (this.completed || this.dispatched || this.cancellationCause != null) {
                throw new IllegalStateException("Async cycle has already been completed or dispatched");
            }

            this.dispatched = true;
            this.timeoutArmed = false;
            if (this.containerActive || this.notificationActive) {
                // The current callback can still fail before ownership is handed back.
                this.dispatchPending = true;
                this.pendingDispatchPath = path;
                return;
            }
        }

        this.dispatchCallback.accept(path);
    }

    @Override
    public synchronized void addListener(AsyncListener listener) {
        this.listeners.add(listener);
    }

    @Override
    public synchronized boolean isCompleted() {
        return this.completed;
    }

    synchronized boolean isAsyncStarted() {
        return this.containerActive || (!this.completed && !this.dispatched);
    }

    synchronized void enterDispatch() {
        boolean asyncWorkActiveOrComplete = this.completed || this.containerActive || this.notificationActive;
        if (asyncWorkActiveOrComplete || this.cancellationCause != null) {
            throw new IllegalStateException("Async dispatch cannot enter this context");
        }

        this.containerActive = true;
        this.timeoutArmed = false;
    }

    void onContainerReturn() {
        boolean deliver;
        boolean dispatch;
        String path;
        synchronized (this) {
            if (!this.containerActive) {
                return;
            }

            this.containerActive = false;
            if (this.cancellationCause != null) {
                return; // RequestManager delivers cancellation after the worker returns.
            }

            dispatch = !this.completed && !this.notificationActive && this.dispatchPending;
            path = this.pendingDispatchPath;
            if (dispatch) {
                this.dispatchPending = false;
                this.pendingDispatchPath = null;
            }
            deliver = this.completed && !this.completionDelivered && !this.notificationActive;
            if (deliver) {
                this.completionDelivered = true;
            } else if (!this.completed && !this.dispatched && !this.notificationActive) {
                this.timeoutStartedNanos = System.nanoTime();
                this.timeoutGeneration++;
                this.timeoutArmed = true;
            }
        }

        if (deliver) {
            deliverCompletion();
        } else if (dispatch) {
            this.dispatchCallback.accept(path);
        }
    }

    // =========================================================================
    // Internal helpers
    // =========================================================================

    /** Records terminal admission without invoking application code on the IO thread. */
    synchronized void cancel(Throwable cause) {
        if (this.completed || this.completionDelivered || this.cancellationCause != null) {
            return;
        }

        this.cancellationCause = cause;
        this.timeoutArmed = false;
        this.dispatched = false;
        this.dispatchPending = false;
        this.pendingDispatchPath = null;
    }

    void onCancellation() {
        synchronized (this) {
            if (this.completionDelivered || this.containerActive || this.notificationActive) {
                return;
            }

            this.completed = true;
            this.notificationActive = true;
        }
        finishNotification(this.cancellationCause);
    }

    private void runCleanup() {
        try {
            this.cleanupCallback.run();
        } catch (Throwable t) {
            logger.warn("Error in async cleanup callback", t);
        }
    }

    private void fireOnComplete() {
        for (AsyncListener l : this.listeners) {
            try {
                l.onComplete(this);
            } catch (Throwable t) {
                logger.warn("AsyncListener.onComplete() threw an exception", t);
            }
        }
    }

    private void fireOnTimeout(Iterator<AsyncListener> expiredListeners) {
        while (expiredListeners.hasNext()) {
            AsyncListener l = expiredListeners.next();
            try {
                l.onTimeout(this);
            } catch (Throwable t) {
                logger.warn("AsyncListener.onTimeout() threw an exception", t);
            }
        }
    }

    /**
     * Gives the current cycle's listeners one opportunity to complete or redispatch after
     * failure. A failed recovery uses the fallback without recursively notifying the same
     * listeners. The fallback and listener callbacks retain request ownership until return.
     */
    public void handleError(Throwable cause) {
        Iterator<AsyncListener> notified;
        synchronized (this) {
            if (this.completed || this.notificationActive || this.cancellationCause != null) {
                return;
            }

            this.notificationActive = true;
            this.timeoutArmed = false;
            this.dispatched = false;
            this.dispatchPending = false;
            this.pendingDispatchPath = null;
            notified = this.errorNotified ? null : this.listeners.iterator();
            this.errorNotified = true;
        }

        try {
            while (notified != null && notified.hasNext()) {
                AsyncListener listener = notified.next();
                try {
                    listener.onError(this, cause);
                } catch (Throwable t) {
                    logger.warn("AsyncListener.onError() threw an exception", t);
                }
            }
        } finally {
            finishNotification(cause);
        }
    }

    /** Selects an expired cycle without entering application code or claiming notification ownership. */
    synchronized long expiredTimeoutGeneration() {
        long timeout = this.timeoutMillis;
        boolean timeoutBlocked = this.completed || this.dispatched || this.containerActive || this.notificationActive || this.cancellationCause != null;
        if (timeoutBlocked || !this.timeoutArmed || timeout <= 0) {
            return 0;
        }

        long elapsed = System.nanoTime() - this.timeoutStartedNanos;
        return elapsed >= TimeUnit.MILLISECONDS.toNanos(timeout) ? this.timeoutGeneration : 0;
    }

    /** Rechecks the selected cycle after RequestManager has acquired its worker ownership. */
    void notifyTimeout(long generation) {
        Iterator<AsyncListener> expiredListeners;
        synchronized (this) {
            if (generation == 0 || generation != expiredTimeoutGeneration()) {
                return;
            }

            this.timeoutArmed = false;
            this.notificationActive = true;
            expiredListeners = this.listeners.iterator();
        }
        try {
            fireOnTimeout(expiredListeners);
        } finally {
            finishNotification(new TimeoutException("Async request timed out"));
        }
    }

    private void finishNotification(Throwable cause) {
        boolean unhandled;
        synchronized (this) {
            unhandled = !this.completed && !this.dispatched && this.cancellationCause == null;
            if (unhandled) {
                // Claim the terminal action before the error handler runs outside the lock.
                this.completed = true;
            }
        }
        try {
            if (unhandled) {
                this.failureCallback.accept(cause);
            }
        } finally {
            boolean deliver;
            boolean dispatch;
            String path;
            for (; ; ) {
                Iterator<AsyncListener> cancelledListeners = null;
                Throwable cancellation;
                synchronized (this) {
                    cancellation = this.cancellationCause;
                    if (cancellation != null) {
                        this.completed = true;
                        if (!this.errorNotified) {
                            this.errorNotified = true;
                            cancelledListeners = this.listeners.iterator();
                        }
                    }
                    if (cancelledListeners == null) {
                        this.notificationActive = false;
                        dispatch = !this.completed && !this.containerActive && this.dispatchPending;
                        path = this.pendingDispatchPath;
                        if (this.completed || dispatch) {
                            this.dispatchPending = false;
                            this.pendingDispatchPath = null;
                        }
                        deliver = this.completed && !this.completionDelivered && !this.containerActive;
                        if (deliver) {
                            this.completionDelivered = true;
                        }
                        break;
                    }
                }
                // A reset during timeout/error notification retains that owner's cleanup order.
                while (cancelledListeners.hasNext()) {
                    try {
                        cancelledListeners.next().onError(this, cancellation);
                    } catch (Throwable failure) {
                        logger.warn("AsyncListener.onError() threw an exception", failure);
                    }
                }
            }
            if (deliver) {
                deliverCompletion();
            } else if (dispatch) {
                this.dispatchCallback.accept(path);
            }
        }
    }

    /**
     * Fires the {@link AsyncListener#onStartAsync} event on all registered listeners.
     * Reinitializes the context when {@code startAsync()} is invoked during redispatch.
     * Previous listeners must register again to observe the new cycle.
     */
    public void fireOnStartAsync() {
        Iterator<AsyncListener> previous;
        synchronized (this) {
            boolean notHandlingDispatch = this.completed || !this.containerActive || !this.dispatched;
            if (notHandlingDispatch || this.notificationActive || this.cancellationCause != null) {
                throw new IllegalStateException("A new async cycle requires a live redispatch");
            }

            this.dispatched = false;
            this.timeoutArmed = false;
            this.timeoutMillis = this.defaultTimeoutMillis;
            this.errorNotified = false;
            previous = this.listeners.iterator();
            this.listeners.clear();
        }

        while (previous.hasNext()) {
            AsyncListener l = previous.next();
            try {
                l.onStartAsync(this);
            } catch (Throwable t) {
                logger.warn("AsyncListener.onStartAsync() threw an exception", t);
            }
        }
    }
}
