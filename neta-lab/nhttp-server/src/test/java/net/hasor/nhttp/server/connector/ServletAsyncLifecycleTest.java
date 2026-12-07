/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.real.LiveServletResponseBuffers;
import net.hasor.nhttp.server.*;
import net.hasor.nhttp.server.cors.CorsConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@Isolated
@ParameterizedClass(autoCloseArguments = false, name = "routed={0}, version={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class ServletAsyncLifecycleTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void normalResponseNotifiesCompletionOnce() throws Exception {
        verifyCompletionNotification(0);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failureBeforeHeadersNotifiesCompletionOnce() throws Exception {
        verifyCompletionNotification(1);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failureAfterHeadersNotifiesCompletionOnce() throws Exception {
        verifyCompletionNotification(2);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failedErrorHandlerNotifiesCompletionOnce() throws Exception {
        verifyCompletionNotification(3);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void corsPreflightNotifiesCompletionOnce() throws Exception {
        verifyCompletionNotification(4);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncResponseNotifiesCompletionOnce() throws Exception {
        verifyCompletionNotification(5);
    }

    private void verifyCompletionNotification(int mode) throws Exception {
        LiveServletResponseBuffers buffers = new LiveServletResponseBuffers();
        AtomicInteger completed = new AtomicInteger();
        AtomicInteger throwingListener = new AtomicInteger();
        AtomicReference<String> metadata = new AtomicReference<>();
        AtomicReference<ServletResponse> captured = new AtomicReference<>();
        AtomicInteger handled = new AtomicInteger();

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                handled.incrementAndGet();
                response.write("body");
                if (mode == 2) {
                    response.flushBuffer();
                }
                if (mode >= 1 && mode <= 3) {
                    throw new IOException("injected request failure");
                }

                if (mode == 5) {
                    request.startAsync().complete();
                }
            }
        }, mode == 3 ? (status, message, cause, request, response) -> {
            response.write("uncommitted error");
            throw new AssertionError("injected error handler failure");
        } : null, mode == 4)) {
            h.server.addListener(new ServerListener() {
                @Override
                public void onRequestCompleted(ServletRequest request, ServletResponse response, long elapsedMillis) {
                    throwingListener.incrementAndGet();
                    throw new AssertionError("injected completion observer failure");
                }
            });
            h.server.addListener(new ServerListener() {
                @Override
                public void onRequestCompleted(ServletRequest request, ServletResponse response, long elapsedMillis) {
                    metadata.set(request.getRequestPath() + " " + request.getHeader("Host"));
                    captured.set(response);
                    completed.incrementAndGet();
                }
            });

            if (mode == 4) {
                h.channel.receiveData(ByteBuf.wrap(("OPTIONS /async " + version + "\r\nHost: localhost\r\n" + "Origin: https://example.test\r\nAccess-Control-Request-Method: GET\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII)));
            } else {
                h.send();
            }
            assertTrue(h.closed.await(3, TimeUnit.SECONDS));
            h.awaitIdle();

            assertEquals(1, completed.get(), "terminal request omitted or duplicated its completion event");
            assertEquals(1, throwingListener.get());
            assertEquals("/async localhost", metadata.get());
            assertEquals(mode == 4 ? 0 : 1, handled.get());

            try {
                buffers.assertCount(0);
            } finally {
                Reference.reachabilityFence(captured.get());
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void synchronousFailureAfterHeadersTerminatesResponseBody() throws Exception {
        verifySynchronousFailureBody(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void synchronousErrorHandlerFailureTerminatesResponseBody() throws Exception {
        verifySynchronousFailureBody(true);
    }

    private void verifySynchronousFailureBody(boolean failingErrorHandler) throws Exception {
        LiveServletResponseBuffers buffers = new LiveServletResponseBuffers();
        CompletableFuture<ServletResponse> captured = new CompletableFuture<>();
        AtomicReference<java.io.OutputStream> output = new AtomicReference<>();

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                output.set(response.getOutputStream());
                captured.complete(response);
                response.write("prefix");
                if (!failingErrorHandler) {
                    response.flushBuffer();
                }
                response.write("unsent");
                throw new IllegalStateException("synchronous failure");
            }
        }, (status, message, cause, request, response) -> {
            response.write("unsent-error-body");
            throw new IOException("error handler failure");
        })) {
            h.send();
            assertTrue(h.closed.await(3, TimeUnit.SECONDS));
            h.awaitIdle();
            ServletResponse response = captured.get(3, TimeUnit.SECONDS);
            buffers.assertCount(0);
            assertThrows(IOException.class, () -> response.write("late"));
            assertThrows(IOException.class, () -> output.get().write(1));
            assertThrows(IOException.class, response::flushBuffer);
        }
    }

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { false, "HTTP/1.0" }, { false, "HTTP/1.1" }, { true, "HTTP/1.0" }, { true, "HTTP/1.1" } });
    }

    private final boolean routed;
    private final String  version;

    public ServletAsyncLifecycleTest(boolean routed, String version) {
        this.routed = routed;
        this.version = version;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void synchronousCompletionReleasesRequestMetadata() throws Exception {
        verifyMetadataRelease(false, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asynchronousCompletionReleasesRequestMetadata() throws Exception {
        verifyMetadataRelease(true, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failedRequestReleasesRequestMetadata() throws Exception {
        verifyMetadataRelease(false, true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodyCleanupExceptionDoesNotRetainConnectionActivity() throws Exception {
        for (boolean async : new boolean[] { false, true }) {
            AtomicReference<ServletRequest> captured = new AtomicReference<>();
            AtomicReference<ByteBuf> body = new AtomicReference<>();
            CompletableFuture<Void> dispatched = new CompletableFuture<>();
            CompletableFuture<Void> successor = new CompletableFuture<>();

            try (Harness h = new Harness(new HttpServlet() {
                @Override
                protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                    ByteBuf content = request.getBody();
                    assertNotNull(content);
                    assertEquals(1, content.refCnt());
                    assertEquals("payload", new String(content.asByteArray(), StandardCharsets.US_ASCII));
                    captured.set(request);
                    body.set(content);

                    // Leave the cached body reference in place to make its container cleanup throw.
                    assertTrue(content.release());
                    assertSame(content, request.getBody());
                    AsyncContext owner = async ? request.startAsync() : null;
                    response.setHeader("Connection", "keep-alive");
                    response.write("complete");
                    if (owner != null) {
                        owner.complete();
                    }
                    dispatched.complete(null);
                }

                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    response.setHeader("Connection", "keep-alive");
                    response.write("successor");
                    successor.complete(null);
                }
            }, null, false, 1000)) {
                h.channel.receiveData(ByteBuf.wrap(("POST /async " + version + "\r\nHost: localhost\r\nConnection: keep-alive\r\nContent-Length: 7\r\n\r\npayload").getBytes(StandardCharsets.US_ASCII)));
                dispatched.get(3, TimeUnit.SECONDS);
                h.awaitIdle();
                String response = h.output();
                assertTrue(response.startsWith(version + " 200 "), response);
                assertEquals("complete", response.substring(response.indexOf("\r\n\r\n") + 4));
                assertFalse(h.channel.isClose());
                assertEquals(0, body.get().refCnt());
                assertNull(captured.get().getBody());
                assertNull(captured.get().getHeader("Host"));
                assertNull(captured.get().getRequestURI());

                h.channel.receiveData(ByteBuf.wrap(("GET /next " + version + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n").getBytes(StandardCharsets.US_ASCII)));
                successor.get(3, TimeUnit.SECONDS);
                h.awaitIdle();
                String nextResponse = h.output().substring(response.length());
                assertTrue(nextResponse.startsWith(version + " 200 "), nextResponse);
                assertTrue(nextResponse.endsWith("\r\n\r\nsuccessor"), nextResponse);
                assertTrue(h.closed.await(4, TimeUnit.SECONDS), "failed cleanup kept an idle connection active");
            }
        }
    }

    private void verifyMetadataRelease(boolean async, boolean fail) throws Exception {
        AtomicReference<ServletRequest> captured = new AtomicReference<>();

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                assertEquals("/async", request.getRequestURI());
                assertEquals("localhost", request.getHeader("Host"));
                assertEquals(version, request.getProtocol());
                captured.set(request);
                if (fail) {
                    throw new IllegalStateException("request failed");
                }

                AsyncContext owner = async ? request.startAsync() : null;
                response.write("complete");
                if (owner != null) {
                    owner.complete();
                }
            }
        }, (status, message, cause, request, response) -> {
            response.setStatus(status);
            response.write("fallback");
        })) {
            h.send();
            h.assertResponse(fail ? 500 : 200, fail ? "fallback" : "complete");
            h.awaitIdle();

            ServletRequest request = captured.get();
            assertNotNull(request);
            assertNull(request.getHeader("Host"), "completed request retained its header entries");
            assertNull(request.getRequestURI(), "completed request retained its request target");
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialErrorListenerCanDispatchRecovery() throws Exception {
        verifyErrorDispatch(true, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void redispatchErrorListenerCanDispatchRecovery() throws Exception {
        verifyErrorDispatch(false, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void errorRecoveryCanStartAnotherCycle() throws Exception {
        verifyErrorDispatch(false, true);
    }

    private void verifyErrorDispatch(boolean initialFailure, boolean newCycle) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger recovered = new AtomicInteger();
        AtomicInteger rejectedStarts = new AtomicInteger();
        AtomicInteger changedStates = new AtomicInteger();

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    if (StringUtils.equals(request.getRequestPath(), "/recovered")) {
                        recovered.incrementAndGet();
                        if (newCycle) {
                            AsyncContext next = request.startAsync();
                            next.setTimeout(0);
                            response.write("recovered");
                            next.complete();
                        } else {
                            response.write("recovered");
                        }
                        return;
                    }
                    throw new IllegalStateException("redispatch failed");
                }

                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onError(AsyncContext owner, Throwable cause) {
                        errors.incrementAndGet();
                        owner.dispatch("/recovered");
                        boolean wasStarted = request.isAsyncStarted();
                        try {
                            request.startAsync();
                        } catch (IllegalStateException expected) {
                            rejectedStarts.incrementAndGet();
                        }
                        if (request.isAsyncStarted() != wasStarted) {
                            changedStates.incrementAndGet();
                        }
                    }

                    @Override
                    public void onStartAsync(AsyncContext owner) {
                        owner.addListener(this);
                    }

                    @Override
                    public void onComplete(AsyncContext owner) {
                        completions.incrementAndGet();
                    }
                });
                started.complete(context);
                if (initialFailure) {
                    throw new IllegalStateException("initial callback failed");
                }

                context.dispatch("/failed");
            }
        })) {
            h.send();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);
            try {
                h.assertResponse("recovered");
                h.awaitIdle();

                assertEquals(1, errors.get());
                assertEquals(1, recovered.get());
                assertEquals(1, completions.get());
                assertEquals(1, rejectedStarts.get());
                assertEquals(0, changedStates.get());
                assertTrue(context.isCompleted());
            } finally {
                context.complete();
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unhandledAsyncTimeoutReturnsAnError() throws Exception {
        verifyUnhandledTimeout(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void throwingTimeoutListenerStillReturnsAnError() throws Exception {
        verifyUnhandledTimeout(true);
    }

    private void verifyUnhandledTimeout(boolean listenerThrows) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CountDownLatch completed = new CountDownLatch(1);
        AtomicInteger timeouts = new AtomicInteger();
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger completions = new AtomicInteger();
        AtomicReference<Throwable> failure = new AtomicReference<>();

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.write("unfinished");
                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onTimeout(AsyncContext owner) {
                        timeouts.incrementAndGet();
                        if (listenerThrows) {
                            throw new IllegalStateException("timeout listener failed");
                        }
                    }

                    @Override
                    public void onError(AsyncContext owner, Throwable cause) {
                        errors.incrementAndGet();
                    }

                    @Override
                    public void onComplete(AsyncContext owner) {
                        completions.incrementAndGet();
                        completed.countDown();
                    }
                });
                started.complete(context);
            }
        }, (status, message, cause, request, response) -> {
            failure.set(cause);
            response.setStatus(status);
            response.write("expired");
        })) {
            h.send();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);
            try {
                h.awaitIdle();
                context.setTimeout(1);

                h.assertResponse(500, "expired");
                assertTrue(completed.await(3, TimeUnit.SECONDS));
                assertInstanceOf(TimeoutException.class, failure.get(), String.valueOf(failure.get()));
                assertEquals(1, timeouts.get());
                assertEquals(0, errors.get());
                assertEquals(1, completions.get());
                assertTrue(context.isCompleted());
            } finally {
                context.complete();
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialAsyncFailureAfterHeadersAbortsItsResponse() throws Exception {
        verifyCommittedAsyncFailure(false, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void redispatchFailureAfterHeadersAbortsItsResponse() throws Exception {
        verifyCommittedAsyncFailure(true, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncTimeoutAfterHeadersAbortsItsResponse() throws Exception {
        verifyCommittedAsyncFailure(false, true);
    }

    private void verifyCommittedAsyncFailure(boolean redispatch, boolean timeout) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CountDownLatch prefix = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(1);
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger timeouts = new AtomicInteger();
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger errorResponses = new AtomicInteger();

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (request.getDispatcherType() != DispatcherType.ASYNC) {
                    AsyncContext context = request.startAsync();
                    context.setTimeout(0);
                    context.addListener(new AsyncListener() {
                        @Override
                        public void onTimeout(AsyncContext owner) {
                            timeouts.incrementAndGet();
                        }

                        @Override
                        public void onError(AsyncContext owner, Throwable cause) {
                            errors.incrementAndGet();
                        }

                        @Override
                        public void onComplete(AsyncContext owner) {
                            completions.incrementAndGet();
                            completed.countDown();
                        }
                    });
                    started.complete(context);
                    if (redispatch) {
                        context.dispatch("/failed");
                        return;
                    }
                }
                response.write("prefix");
                response.flushBuffer();
                prefix.countDown();
                if (!timeout) {
                    await(release);
                    throw new IllegalStateException("async failure after headers");
                }
            }
        }, (status, message, cause, request, response) -> {
            errorResponses.incrementAndGet();
            response.write("unexpected-second-response");
        })) {
            h.send();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);
            try {
                assertTrue(prefix.await(3, TimeUnit.SECONDS));
                assertTrue(h.output().contains("prefix"), h.output());
                if (timeout) {
                    h.awaitIdle();
                    context.setTimeout(1);
                } else {
                    release.countDown();
                }

                h.assertResponse(200, StringUtils.equals(version, "HTTP/1.1") ? "6\r\nprefix\r\n" : "prefix");
                assertTrue(completed.await(3, TimeUnit.SECONDS));
                assertEquals(timeout ? 0 : 1, errors.get());
                assertEquals(timeout ? 1 : 0, timeouts.get());
                assertEquals(1, completions.get());
                assertEquals(0, errorResponses.get());
                assertTrue(context.isCompleted());
            } finally {
                release.countDown();
                context.complete();
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fallbackErrorHandlerRejectsConcurrentDispatch() throws Exception {
        verifyFallbackOwnership(true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fallbackErrorHandlerRetainsOwnershipAfterConcurrentCompletion() throws Exception {
        verifyFallbackOwnership(false);
    }

    private void verifyFallbackOwnership(boolean dispatch) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger recoveries = new AtomicInteger();

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    recoveries.incrementAndGet();
                    response.write("unexpected-recovery");
                    return;
                }

                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onComplete(AsyncContext owner) {
                        completions.incrementAndGet();
                    }
                });
                started.complete(context);
                throw new IllegalStateException("initial async failure");
            }
        }, (status, message, cause, request, response) -> {
            entered.countDown();
            try {
                if (!release.await(3, TimeUnit.SECONDS)) {
                    throw new IOException("error handler was not released");
                }
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IOException(failure);
            }
            response.setStatus(status);
            response.write("fallback");
        })) {
            h.send();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                if (dispatch) {
                    assertThrows(IllegalStateException.class, () -> context.dispatch("/recovered"));
                } else {
                    context.complete();
                }

                assertEquals(0, completions.get());
                assertEquals("", h.output());
                release.countDown();
                h.assertResponse(500, "fallback");
                h.awaitIdle();

                assertEquals(1, completions.get());
                assertEquals(0, recoveries.get());
                assertTrue(context.isCompleted());
            } finally {
                release.countDown();
                context.complete();
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialFailureReplacesPendingDispatchWithRecovery() throws Exception {
        verifyPendingDispatchFailure(false, true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void newCycleFailureReplacesPendingDispatchWithRecovery() throws Exception {
        verifyPendingDispatchFailure(true, true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialFailureCompletesWithoutRunningPendingDispatch() throws Exception {
        verifyPendingDispatchFailure(false, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void newCycleFailureCompletesWithoutRunningPendingDispatch() throws Exception {
        verifyPendingDispatchFailure(true, false);
    }

    private void verifyPendingDispatchFailure(boolean reentered, boolean recover) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        IllegalStateException failure = new IllegalStateException("callback failed after dispatch");
        AtomicReference<Throwable> notified = new AtomicReference<>();
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger obsolete = new AtomicInteger();
        AtomicInteger recoveries = new AtomicInteger();

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    if (StringUtils.equals(request.getRequestPath(), "/obsolete")) {
                        obsolete.incrementAndGet();
                        response.write("obsolete");
                        return;
                    }
                    if (StringUtils.equals(request.getRequestPath(), "/recovered")) {
                        recoveries.incrementAndGet();
                        response.write("recovered");
                        return;
                    }

                    AsyncContext context = request.startAsync();
                    context.setTimeout(0);
                    context.dispatch("/obsolete");
                    throw failure;
                }

                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onError(AsyncContext owner, Throwable cause) {
                        errors.incrementAndGet();
                        notified.set(cause);
                        if (recover) {
                            owner.dispatch("/recovered");
                        } else {
                            try {
                                response.setStatus(202);
                                response.write("completed");
                            } catch (IOException e) {
                                throw new IllegalStateException(e);
                            }
                            owner.complete();
                        }
                    }

                    @Override
                    public void onStartAsync(AsyncContext owner) {
                        owner.addListener(this);
                    }

                    @Override
                    public void onComplete(AsyncContext owner) {
                        completions.incrementAndGet();
                    }
                });
                started.complete(context);
                context.dispatch(reentered ? "/failing-cycle" : "/obsolete");
                if (!reentered) {
                    throw failure;
                }
            }
        })) {
            h.send();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);
            try {
                h.assertResponse(recover ? 200 : 202, recover ? "recovered" : "completed");
                h.awaitIdle();

                assertEquals(1, errors.get());
                assertSame(failure, notified.get());
                assertEquals(1, completions.get());
                assertEquals(0, obsolete.get());
                assertEquals(recover ? 1 : 0, recoveries.get());
                assertTrue(context.isCompleted());
            } finally {
                context.complete();
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void newCycleNotifiesItsOwnErrorListeners() throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger restarts = new AtomicInteger();
        AtomicInteger completions = new AtomicInteger();
        AtomicReference<AsyncContext> restarted = new AtomicReference<>();

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    switch (request.getRequestPath()) {
                        case "/recovered":
                            AsyncContext next = request.startAsync();
                            restarted.set(next);
                            next.setTimeout(0);
                            next.dispatch("/failed-again");
                            return;
                        case "/finished":
                            response.write("recovered-twice");
                            return;
                        default:
                            throw new IllegalStateException(request.getRequestPath());
                    }
                }
                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onError(AsyncContext owner, Throwable cause) {
                        int attempt = errors.incrementAndGet();
                        if (attempt <= 2) {
                            owner.dispatch(attempt == 1 ? "/recovered" : "/finished");
                        }
                    }

                    @Override
                    public void onStartAsync(AsyncContext owner) {
                        restarts.incrementAndGet();
                        owner.addListener(this);
                    }

                    @Override
                    public void onComplete(AsyncContext owner) {
                        completions.incrementAndGet();
                    }
                });
                started.complete(context);
                context.dispatch("/failed");
            }
        })) {
            h.send();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);
            try {
                h.assertResponse("recovered-twice");
                h.awaitIdle();

                assertEquals(2, errors.get());
                assertEquals(1, restarts.get());
                assertEquals(1, completions.get());
                assertSame(context, restarted.get());
                assertTrue(context.isCompleted());
            } finally {
                context.complete();
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialAsyncFailureCompletesItsContext() throws Exception {
        verifyInitialAsyncFailure(false, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialAsyncFailureAllowsListenerCompletion() throws Exception {
        verifyInitialAsyncFailure(true, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialAsyncFailureSurvivesAThrowingListener() throws Exception {
        verifyInitialAsyncFailure(false, true);
    }

    private void verifyInitialAsyncFailure(boolean recover, boolean listenerThrows) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        IllegalStateException failure = new IllegalStateException("initial async callback failed");
        AtomicReference<Throwable> notified = new AtomicReference<>();
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger errorResponses = new AtomicInteger();
        AtomicInteger trailingListeners = new AtomicInteger();

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onError(AsyncContext owner, Throwable cause) {
                        notified.set(cause);
                        if (listenerThrows) {
                            throw new IllegalStateException("error listener failed");
                        }

                        if (recover) {
                            try {
                                owner.getResponse().setStatus(202);
                                owner.getResponse().write("recovered");
                                owner.complete();
                            } catch (IOException failed) {
                                throw new IllegalStateException(failed);
                            }
                        }
                    }

                    @Override
                    public void onComplete(AsyncContext owner) {
                        completions.incrementAndGet();
                    }
                });
                context.addListener(new AsyncListener() {
                    @Override
                    public void onError(AsyncContext owner, Throwable cause) {
                        trailingListeners.incrementAndGet();
                    }
                });
                if (!recover) {
                    response.write("uncommitted success");
                }
                started.complete(context);
                throw failure;
            }
        }, (status, message, cause, request, response) -> {
            errorResponses.incrementAndGet();
            response.setStatus(status);
            response.write("fallback");
        })) {
            h.send();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);
            try {
                h.awaitIdle();
                assertSame(failure, notified.get());
                assertEquals(1, trailingListeners.get());
                assertTrue(context.isCompleted(), "failed async request was left alive");
                assertEquals(1, completions.get());
                assertEquals(recover ? 0 : 1, errorResponses.get());
                h.assertResponse(recover ? 202 : 500, recover ? "recovered" : "fallback");
                context.complete();
                assertEquals(1, completions.get());
            } finally {
                context.complete();
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aSecondStartWithoutRedispatchIsRejected() throws Exception {
        CompletableFuture<Throwable> rejected = new CompletableFuture<>();

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                AsyncContext context = request.startAsync();
                try {
                    request.startAsync();
                    rejected.complete(null);
                } catch (IllegalStateException expected) {
                    rejected.complete(expected);
                }
                response.write("ok");
                context.complete();
            }
        })) {
            h.send();
            assertInstanceOf(IllegalStateException.class, rejected.get(3, TimeUnit.SECONDS));
            h.assertResponse("ok");
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void timeoutDoesNotRunBeforeTheContainerCallbackReturns() throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger timeouts = new AtomicInteger();

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                AsyncContext context = request.startAsync();
                context.setTimeout(1);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onTimeout(AsyncContext ignored) {
                        timeouts.incrementAndGet();
                    }
                });
                response.write("ok");
                started.complete(context);
                await(release);
            }
        })) {
            h.send();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);
            try {
                h.awaitWatchdogScan();

                assertEquals(0, timeouts.get());
                assertFalse(context.isCompleted());
                assertEquals("", h.output());
                context.complete();
            } finally {
                release.countDown();
                context.complete();
            }

            h.assertResponse("ok");
            assertEquals(0, timeouts.get());
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void timeoutListenerRedispatchDoesNotCompleteItsNewCycle() throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CompletableFuture<AsyncContext> restarted = new CompletableFuture<>();
        AtomicInteger timeouts = new AtomicInteger();

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) {
                AsyncContext context = request.startAsync();
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    context.setTimeout(0);
                    restarted.complete(context);
                    return;
                }

                context.setTimeout(1);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onTimeout(AsyncContext expired) {
                        timeouts.incrementAndGet();
                        expired.dispatch("/recovered");
                    }
                });
                started.complete(context);
            }
        })) {
            h.send();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);
            try {
                h.awaitIdle();
                assertSame(context, restarted.get(3, TimeUnit.SECONDS));
                h.awaitIdle();

                assertEquals(1, timeouts.get());
                assertFalse(context.isCompleted());
                assertEquals("", h.output());
                context.getResponse().write("recovered");
                context.complete();
                h.assertResponse("recovered");
            } finally {
                context.complete();
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void timeoutRedispatchWaitsUntilItsListenersReturn() throws Exception {
        verifyTimeoutHandoff(true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void timeoutCompletionWaitsUntilItsListenersReturn() throws Exception {
        verifyTimeoutHandoff(false);
    }

    private void verifyTimeoutHandoff(boolean redispatch) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CompletableFuture<AsyncContext> restarted = new CompletableFuture<>();
        CountDownLatch notification = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger remainingListeners = new AtomicInteger();
        AtomicInteger completions = new AtomicInteger();
        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                AsyncContext context = request.startAsync();
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    context.setTimeout(0);
                    restarted.complete(context);
                    return;
                }

                response.write("timeout");
                context.setTimeout(1);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onTimeout(AsyncContext expired) {
                        if (redispatch) {
                            expired.dispatch("/recovered");
                        } else {
                            expired.complete();
                        }
                        notification.countDown();
                        try {
                            await(release);
                        } catch (IOException failure) {
                            throw new IllegalStateException(failure);
                        }
                    }

                    @Override
                    public void onComplete(AsyncContext ignored) {
                        completions.incrementAndGet();
                    }
                });
                context.addListener(new AsyncListener() {
                    @Override
                    public void onTimeout(AsyncContext ignored) {
                        remainingListeners.incrementAndGet();
                    }
                });
                started.complete(context);
            }
        })) {
            h.send();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);
            try {
                h.awaitIdle();
                assertTrue(notification.await(3, TimeUnit.SECONDS));
                h.awaitWatchdogScan();

                assertFalse(restarted.isDone(), "new cycle entered while timeout listeners owned the request");
                assertEquals("", h.output());
                assertEquals(0, completions.get());
                release.countDown();
                h.awaitIdle();
                assertEquals(1, remainingListeners.get());
                if (redispatch) {
                    assertSame(context, restarted.get(3, TimeUnit.SECONDS));
                    h.awaitIdle();
                    assertFalse(context.isCompleted());
                    context.complete();
                }

                h.assertResponse("timeout");
                assertEquals(redispatch ? 0 : 1, completions.get());
            } finally {
                release.countDown();
                context.complete();
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentCompletionIsDeliveredOnceAfterCallbackReturn() throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger completions = new AtomicInteger();
        ExecutorService completers = Executors.newFixedThreadPool(8);

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                AsyncContext context = request.startAsync();
                context.addListener(new AsyncListener() {
                    @Override
                    public void onComplete(AsyncContext ignored) {
                        completions.incrementAndGet();
                    }
                });
                response.write("once");
                started.complete(context);
                await(release);
            }
        })) {
            h.send();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);
            try {
                List<Future<?>> attempts = new ArrayList<>();
                for (int i = 0; i < 128; i++) {
                    attempts.add(completers.submit(context::complete));
                }
                for (Future<?> attempt : attempts) {
                    attempt.get(3, TimeUnit.SECONDS);
                }

                assertEquals(0, completions.get());
                assertEquals("", h.output());
            } finally {
                release.countDown();
                context.complete();
            }
            h.assertResponse("once");
            h.awaitIdle();
            assertEquals(1, completions.get());
        } finally {
            release.countDown();
            completers.shutdownNow();
            assertTrue(completers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    private static void await(CountDownLatch latch) throws IOException {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IOException("test did not release its callback");
            }
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IOException(failure);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionCloseCompletesAnIdleAsyncOwner() throws Exception {
        verifyConnectionCancellation(0, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionCloseWaitsForTheActiveAsyncCallback() throws Exception {
        verifyConnectionCancellation(1, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationBeforeStartAsyncIsRetained() throws Exception {
        verifyConnectionCancellation(2, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedCancellationSchedulingStillCompletesTheOwner() throws Exception {
        verifyConnectionCancellation(0, true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationExecutorRuntimeFailureStillCompletesTheOwner() throws Exception {
        verifyConnectionCancellation(0, false, new IllegalStateException("cancellation executor failed"));
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationExecutorErrorStillCompletesTheOwner() throws Exception {
        verifyConnectionCancellation(0, false, new AssertionError("cancellation executor failed"));
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationExecutorEnqueueThenThrowCompletesOnlyOnce() throws Exception {
        verifyConnectionCancellation(0, false, new IllegalStateException("failure after admission"), 1);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationExecutorRunThenThrowCompletesOnlyOnce() throws Exception {
        verifyConnectionCancellation(0, false, new AssertionError("failure after execution"), 2);
    }

    private void verifyConnectionCancellation(int phase, boolean rejectScheduling) throws Exception {
        verifyConnectionCancellation(phase, rejectScheduling, null);
    }

    private void verifyConnectionCancellation(int phase, boolean rejectScheduling, Throwable submissionFailure) throws Exception {
        verifyConnectionCancellation(phase, rejectScheduling, submissionFailure, 0);
    }

    private void verifyConnectionCancellation(int phase, boolean rejectScheduling, Throwable submissionFailure, int acceptedBeforeFailure) throws Exception {
        LiveServletResponseBuffers buffers = new LiveServletResponseBuffers();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(1);
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CompletableFuture<String> retainedHeader = new CompletableFuture<>();
        CompletableFuture<Throwable> error = new CompletableFuture<>();
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger fallbacks = new AtomicInteger();

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                entered.countDown();
                if (phase == 2) {
                    await(release);
                }
                AsyncContext owner = request.startAsync();
                owner.setTimeout(0);
                owner.addListener(new AsyncListener() {
                    @Override
                    public void onError(AsyncContext context, Throwable cause) {
                        errors.incrementAndGet();
                        error.complete(cause);
                    }

                    @Override
                    public void onComplete(AsyncContext context) {
                        completions.incrementAndGet();
                        completed.countDown();
                    }
                });
                started.complete(owner);
                if (phase == 1) {
                    await(release);
                }
                response.write("discarded-after-cancellation");
                retainedHeader.complete(request.getHeader("Host"));
            }
        }, (status, message, cause, request, response) -> fallbacks.incrementAndGet())) {
            try {
                h.send();
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                if (phase != 2) {
                    started.get(3, TimeUnit.SECONDS);
                }
                if (phase == 0) {
                    h.awaitIdle();
                }
                if (rejectScheduling) {
                    h.workers.shutdown();
                    assertTrue(h.workers.awaitTermination(3, TimeUnit.SECONDS));
                }
                h.acceptedBeforeFailure = acceptedBeforeFailure;
                h.submissionFailure.set(submissionFailure);
                h.channel.closeNow();
                assertTrue(h.closed.await(3, TimeUnit.SECONDS));
                if (phase != 0) {
                    assertEquals(0, completions.get());
                }
                release.countDown();
                AsyncContext owner = started.get(3, TimeUnit.SECONDS);
                assertEquals("localhost", retainedHeader.get(3, TimeUnit.SECONDS));
                assertTrue(completed.await(3, TimeUnit.SECONDS));
                if (acceptedBeforeFailure != 0) {
                    h.awaitIdle();
                }

                assertInstanceOf(CancellationException.class, error.get(3, TimeUnit.SECONDS));
                assertEquals(1, errors.get());
                assertEquals(1, completions.get());
                assertEquals(0, fallbacks.get());
                assertEquals("", h.output());
                assertTrue(owner.isCompleted());
                assertThrows(IllegalStateException.class, owner::dispatch);
                buffers.awaitCount(0);
                assertThrows(IOException.class, () -> owner.getResponse().write("late"));
                assertThrows(IOException.class, () -> owner.getResponse().getOutputStream().write(1));
                assertThrows(IOException.class, () -> owner.getResponse().flushBuffer());

            } finally {
                release.countDown();
                if (started.isDone() && !started.isCompletedExceptionally()) {
                    AsyncContext owner = started.get();
                    owner.complete();
                }
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void timeoutExecutorFailuresAndInlineExecutionNeverEnterTheScanner() throws Exception {
        for (int mode = 0; mode < 6; mode++) {
            CompletableFuture<AsyncContext> started = new CompletableFuture<>();
            CompletableFuture<Thread> entered = new CompletableFuture<>();
            CountDownLatch release = new CountDownLatch(1);
            CountDownLatch completed = new CountDownLatch(1);
            AtomicInteger notifications = new AtomicInteger();
            AtomicInteger completions = new AtomicInteger();
            try (Harness h = new Harness(new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    response.write("timeout");
                    AsyncContext context = request.startAsync();
                    context.setTimeout(0);
                    context.addListener(new AsyncListener() {
                        @Override
                        public void onTimeout(AsyncContext owner) {
                            notifications.incrementAndGet();
                            owner.complete();
                            entered.complete(Thread.currentThread());
                            try {
                                await(release);
                            } catch (IOException failure) {
                                throw new IllegalStateException(failure);
                            }
                        }

                        @Override
                        public void onComplete(AsyncContext owner) {
                            completions.incrementAndGet();
                            completed.countDown();
                        }
                    });
                    started.complete(context);
                }
            })) {
                h.send();
                AsyncContext context = started.get(3, TimeUnit.SECONDS);
                try {
                    h.awaitIdle();
                    if (mode == 5) {
                        h.inlineSubmission = true;
                    } else {
                        h.acceptedBeforeFailure = mode == 3 ? 1 : mode == 4 ? 2 : 0;
                        h.submissionFailure.set(mode == 0 ? new RejectedExecutionException("rejected timeout") : mode == 2 ? new AssertionError("failed timeout executor") : new IllegalStateException("failed timeout executor"));
                    }
                    context.setTimeout(1);
                    Thread callbackThread = entered.get(3, TimeUnit.SECONDS);
                    assertNotEquals(h.watchdogId, callbackThread.getId(), "timeout listener ran on the scanner");
                    h.awaitWatchdogScan();
                    h.awaitWatchdogScan();

                    assertEquals(1, notifications.get());
                    assertEquals(0, completions.get());
                    assertEquals("", h.output());
                    release.countDown();

                    h.assertResponse("timeout");
                    assertTrue(completed.await(3, TimeUnit.SECONDS));
                    assertEquals(1, notifications.get());
                    assertEquals(1, completions.get());
                } finally {
                    h.inlineSubmission = false;
                    release.countDown();
                    context.complete();
                }
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void queuedTimeoutCannotNotifyACompletedCancelledOrRedispatchedCycle() throws Exception {
        for (int mode = 0; mode < 5; mode++) {
            TimeoutRetention retention = verifyQueuedTimeout(mode);
            if (retention != null) {
                retention.awaitReleased();
            }
        }
    }

    private TimeoutRetention verifyQueuedTimeout(int mode) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CompletableFuture<AsyncContext> restarted = new CompletableFuture<>();
        AtomicInteger notifications = new AtomicInteger();
        CountDownLatch completed = new CountDownLatch(1);

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    restarted.complete(context);
                    return;
                }

                response.write("body");
                context.addListener(new AsyncListener() {
                    @Override
                    public void onTimeout(AsyncContext owner) {
                        notifications.incrementAndGet();
                    }

                    @Override
                    public void onComplete(AsyncContext owner) {
                        completed.countDown();
                    }
                });
                started.complete(context);
            }
        })) {
            h.send();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);
            try {
                h.awaitIdle();
                h.captureSubmission = true;
                context.setTimeout(1);
                Runnable stale = h.capturedSubmission.get(3, TimeUnit.SECONDS);
                h.awaitWatchdogScan();
                h.awaitWatchdogScan();
                h.captureSubmission = false;
                if (mode == 0) {
                    context.complete();
                } else if (mode == 1) {
                    h.channel.closeNow();
                } else if (mode == 2) {
                    context.dispatch("/next-cycle");
                    assertSame(context, restarted.get(3, TimeUnit.SECONDS));
                } else {
                    context.setTimeout(mode == 3 ? 0 : TimeUnit.HOURS.toMillis(1));
                }
                h.awaitIdle();
                if (mode < 2) {
                    assertTrue(completed.await(3, TimeUnit.SECONDS));
                }
                h.workers.submit(stale).get(3, TimeUnit.SECONDS);
                assertEquals(0, notifications.get());
                if (mode >= 2) {
                    assertFalse(context.isCompleted());
                    context.complete();
                }
                if (mode != 1) {
                    h.assertResponse("body");
                }
                return mode < 2 ? new TimeoutRetention(stale, context, h.server) : null;
            } finally {
                h.captureSubmission = false;
                context.complete();
            }
        }
    }

    private static final class TimeoutRetention {
        private final Runnable task;
        private final WeakReference<AsyncContext> context;
        private final WeakReference<NetaHttpServer> server;

        private TimeoutRetention(Runnable task, WeakReference<AsyncContext> context, WeakReference<NetaHttpServer> server) {
            this.task = task;
            this.context = context;
            this.server = server;
        }

        private TimeoutRetention(Runnable task, AsyncContext context, NetaHttpServer server) {
            this(task, new WeakReference<>(context), new WeakReference<>(server));
        }

        private void awaitReleased() throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
            while ((!this.context.refersTo(null) || !this.server.refersTo(null)) && System.nanoTime() < deadline) {
                System.gc();
                Thread.sleep(25);
            }

            try {
                assertTrue(this.context.refersTo(null), "a retained timeout task still owns the completed request");
                assertTrue(this.server.refersTo(null), "a retained timeout task still owns the closed server");
            } finally {
                Reference.reachabilityFence(this.task);
            }
        }

        public Runnable getTask() {
            return this.task;
        }

        public WeakReference<AsyncContext> getContext() {
            return this.context;
        }

        public WeakReference<NetaHttpServer> getServer() {
            return this.server;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof TimeoutRetention other
                && java.util.Objects.equals(this.task, other.task)
                && java.util.Objects.equals(this.context, other.context)
                && java.util.Objects.equals(this.server, other.server);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.task);
            hash = 31 * hash + java.util.Objects.hashCode(this.context);
            hash = 31 * hash + java.util.Objects.hashCode(this.server);
            return hash;
        }

        @Override
        public String toString() {
            return "TimeoutRetention[task=" + this.task + ", context=" + this.context + ", server=" + this.server + "]";
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void saturatedTimeoutFallbackRetainsOneTaskPerRequestAndRetries() throws Exception {
        int count = 12;
        BlockingQueue<AsyncContext> owners = new LinkedBlockingQueue<>();
        CountDownLatch entered = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(count);
        AtomicInteger notifications = new AtomicInteger();
        List<VrtChannel> channels = new ArrayList<>();

        try (Harness h = new Harness(new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) {
                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onTimeout(AsyncContext owner) {
                        notifications.incrementAndGet();
                        entered.countDown();
                        try {
                            await(release);
                        } catch (IOException failure) {
                            throw new IllegalStateException(failure);
                        }
                        owner.complete();
                    }

                    @Override
                    public void onComplete(AsyncContext owner) {
                        completed.countDown();
                    }
                });
                owners.add(context);
            }
        })) {
            try {
                for (int i = 0; i < count; i++) {
                    VrtChannel channel = h.openVirtualChannel();
                    channels.add(channel);
                    channel.receiveData(ByteBuf.wrap(("GET /async " + version + "\r\nHost: localhost\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII)));
                }
                List<AsyncContext> contexts = new ArrayList<>();
                for (int i = 0; i < count; i++) {
                    AsyncContext owner = owners.poll(3, TimeUnit.SECONDS);
                    assertNotNull(owner);
                    contexts.add(owner);
                }
                h.awaitIdle();
                h.inlineSubmission = true;
                for (AsyncContext owner : contexts) {
                    owner.setTimeout(1);
                }
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                h.awaitWatchdogScan();
                h.awaitWatchdogScan();
                assertEquals(2, notifications.get(), "fallback must remain bounded while listeners are blocked");
                List<Runnable> initialTasks = new ArrayList<>(h.inlineTasks);
                assertEquals(count, initialTasks.size(), "scanner must not resubmit accepted tasks to the application executor");
                Set<Runnable> timeoutTasks = Collections.newSetFromMap(new IdentityHashMap<>());
                timeoutTasks.addAll(initialTasks);
                assertEquals(count, timeoutTasks.size(), "each request must own a distinct timeout task");
                Class<?> timeoutType = initialTasks.get(0).getClass();
                for (Runnable task : initialTasks)
                    assertSame(timeoutType, task.getClass());
                release.countDown();
                assertTrue(completed.await(12, TimeUnit.SECONDS), "watchdog did not retry all retained timeout tasks");
                assertEquals(count, notifications.get());
                // Connection closure may submit a different cancellation task after completion.
                Map<Runnable, Integer> submissions = new IdentityHashMap<>();
                for (Runnable task : h.inlineTasks) {
                    if (task.getClass() == timeoutType) {
                        assertTrue(timeoutTasks.contains(task), "scanner created another timeout task");
                        submissions.merge(task, 1, Integer::sum);
                    }
                }
                for (Runnable task : timeoutTasks) {
                    assertEquals(Integer.valueOf(1), submissions.get(task), "timeout task was resubmitted");
                }
            } finally {
                release.countDown();
                h.inlineSubmission = false;
                for (VrtChannel channel : channels)
                    channel.closeNow();
            }
        } finally {
            release.countDown();
        }
    }

    private final class Harness implements AutoCloseable {
        private final    AtomicReference<Throwable>  submissionFailure  = new AtomicReference<>();
        private final    CompletableFuture<Runnable> capturedSubmission = new CompletableFuture<>();
        private volatile boolean                     captureSubmission;
        private volatile boolean                     inlineSubmission;
        private final    Queue<Runnable>             inlineTasks        = new ConcurrentLinkedQueue<>();
        private volatile int                         acceptedBeforeFailure;
        private final    ExecutorService             workers            = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
            @Override
            public void execute(Runnable command) {
                if (captureSubmission) {
                    if (!capturedSubmission.complete(command)) {
                        throw new AssertionError("duplicate queued timeout");
                    }
                    return;
                }
                if (inlineSubmission) {
                    inlineTasks.add(command);
                    command.run();
                    return;
                }

                Throwable failure = submissionFailure.getAndSet(null);
                if (failure != null) {
                    if (acceptedBeforeFailure == 1) {
                        super.execute(command);
                    }
                    if (acceptedBeforeFailure == 2) {
                        command.run();
                    }
                }
                if (failure instanceof RuntimeException) {
                    throw (RuntimeException) failure;
                }
                if (failure instanceof Error) {
                    throw (Error) failure;
                }

                super.execute(command);
            }
        };
        private final    NetaHttpServer              server             = new NetaHttpServer().http2(routed).executor(this.workers);
        private final    ByteArrayOutputStream       wire               = new ByteArrayOutputStream();
        private final    CountDownLatch              closed             = new CountDownLatch(1);
        private final    VrtChannel                  channel;
        private final    long                        watchdogId;

        private Harness(HttpServlet servlet) throws Exception {
            this(servlet, null);
        }

        private Harness(HttpServlet servlet, ErrorHandler errorHandler) throws Exception {
            this(servlet, errorHandler, false);
        }

        private Harness(HttpServlet servlet, ErrorHandler errorHandler, boolean cors) throws Exception {
            this(servlet, errorHandler, cors, 60000);
        }

        private Harness(HttpServlet servlet, ErrorHandler errorHandler, boolean cors, long idleTimeoutMillis) throws Exception {
            this.server.connectionIdleTimeout(idleTimeoutMillis);
            if (errorHandler != null) {
                this.server.errorHandler(errorHandler);
            }
            if (cors) {
                this.server.cors(CorsConfig.builder().allowAnyOrigin().allowMethods("GET").build());
            }
            this.server.addServlet("/*", servlet);
            ThreadMXBean threads = ManagementFactory.getThreadMXBean();
            Set<Long> before = new HashSet<>();
            for (long id : threads.getAllThreadIds()) {
                before.add(id);
            }

            ServletTestTransport.start(this.server, false);
            this.watchdogId = Arrays.stream(threads.getThreadInfo(threads.getAllThreadIds())).filter(Objects::nonNull).filter(info -> !before.contains(info.getThreadId()) && StringUtils.equals("neta-async-watchdog", info.getThreadName())).mapToLong(ThreadInfo::getThreadId).findFirst().orElseThrow(() -> new AssertionError("server watchdog thread did not start"));

            this.channel = this.openVirtualChannel();
            this.channel.onClose(ignored -> this.closed.countDown());
            this.channel.subscribe(p -> p.isOutbound() && p.isSuccess(), SubscribeMode.SYNC, p -> {
                if (p.getData() instanceof ByteBuf bytes) {
                    synchronized (this.wire) {
                        this.wire.writeBytes(bytes.asByteArray());
                    }
                }
            });
        }

        private VrtChannel openVirtualChannel() throws Exception {
            return (VrtChannel) this.server.getNetManager().connectSync(new VrtSocketAddress(1), ServletTestTransport.listener(this.server).getInitializer(), VrtSoConfig.asServer());
        }

        private void send() {
            this.channel.receiveData(ByteBuf.wrap(("GET /async " + version + "\r\nHost: localhost\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII)));
        }

        private String output() {
            synchronized (this.wire) {
                return this.wire.toString(StandardCharsets.US_ASCII);
            }
        }

        private void awaitIdle() throws Exception {
            this.workers.submit(() -> {
            }).get(3, TimeUnit.SECONDS);
        }

        private void awaitWatchdogScan() throws InterruptedException {
            ThreadMXBean threads = ManagementFactory.getThreadMXBean();
            ThreadInfo current = threads.getThreadInfo(this.watchdogId);
            assertNotNull(current);

            // The watchdog has one periodic task. Its next timed scheduler wait follows a scan.
            long waits = current.getWaitedCount();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (System.nanoTime() < deadline) {
                ThreadInfo next = threads.getThreadInfo(this.watchdogId, 15);
                assertNotNull(next);
                if (next.getWaitedCount() > waits && next.getThreadState() == Thread.State.TIMED_WAITING && Arrays.stream(next.getStackTrace()).anyMatch(frame -> StringUtils.equals(frame.getClassName(), "java.util.concurrent.ScheduledThreadPoolExecutor$DelayedWorkQueue"))) {
                    return;
                }
                Thread.sleep(5);
            }
            fail("watchdog did not finish a scheduled scan");
        }

        private void assertResponse(String body) throws Exception {
            assertResponse(200, body);
        }

        private void assertResponse(int status, String body) throws Exception {
            assertTrue(this.closed.await(3, TimeUnit.SECONDS));
            String response = output();
            assertTrue(response.startsWith(version + " " + status + " "), response);
            assertEquals(body, response.substring(response.indexOf("\r\n\r\n") + 4));
        }

        @Override
        public void close() throws Exception {
            this.channel.closeNow();
            this.server.stop();
            this.workers.shutdownNow();
            assertTrue(this.workers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }
}
