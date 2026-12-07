/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.lang.ref.Reference;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.codec.http.HttpProtocolException;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import net.hasor.nhttp.server.connector.BackpressureStrategy;
import okhttp3.internal.concurrent.TaskRunner;
import okhttp3.internal.http2.*;
import okio.Buffer;
import okio.BufferedSink;
import okio.BufferedSource;
import okio.Okio;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedClass;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, quoteTextArguments = false)
@Isolated("Observes live servlet response buffers")
public abstract class ServletHttp2ErrorInteropTest {
    private static ServletInteropTls tls;
    private final  String            transport;

    public ServletHttp2ErrorInteropTest(String transport) {
        this.transport = transport;
    }

    @BeforeAll
    public static void prepareTrust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectorRejectionsRespectConnectionOutputBudget() throws Exception {
        verifyRejectionOutputBudget(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void executorRejectionsRespectConnectionOutputBudget() throws Exception {
        verifyRejectionOutputBudget(true);
    }

    private void verifyRejectionOutputBudget(boolean executorRejection) throws Exception {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long originalBytes = metric.totalActiveBytes();
        long originalAllocations = metric.totalActiveAllocations();
        AtomicInteger rejectedSubmissions = new AtomicInteger();
        AtomicReference<Boolean> rejectSubmissions = new AtomicReference<>(executorRejection);
        ThreadPoolExecutor workers = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
            @Override
            public void execute(Runnable command) {
                if (rejectSubmissions.get()) {
                    rejectedSubmissions.incrementAndGet();
                    throw new java.util.concurrent.RejectedExecutionException("admission test");
                }
                super.execute(command);
            }
        };
        NetaHttpServer server = new NetaHttpServer().http2(true).executor(workers).maxContentLength(1).responseOutputLimits(ResponseOutputLimits.builder().chunkBytes(16).responsePendingBytes(128).connectionPendingBytes(256).writeTimeoutMillis(0).build());

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.write("available");
            }
        });

        try (Peer peer = new Peer(server)) {
            verifyRejectionBurst(peer, executorRejection, false);
            verifyRejectionBurst(peer, executorRejection, true);
            verifyRejectionBurst(peer, executorRejection, false);
            if (executorRejection) {
                assertEquals(48, rejectedSubmissions.get());
            }

            peer.connection.getWriter().settings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 65535));
            peer.connection.writePingAndAwaitPong();
            rejectSubmissions.set(false);
            assertAvailable(peer);
        } finally {
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
        }

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline && (originalBytes != metric.totalActiveBytes() || originalAllocations != metric.totalActiveAllocations()))
            Thread.sleep(5);

        assertEquals(originalBytes, metric.totalActiveBytes());
        assertEquals(originalAllocations, metric.totalActiveAllocations());
    }

    private void verifyRejectionBurst(Peer peer, boolean executorRejection, boolean cancel) throws Exception {
        String expectedBody = "<html><body><h1>" + (executorRejection ? "503 Service Unavailable" : "413 Payload Too Large") + "</h1></body></html>";
        int bodyBytes = expectedBody.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        int expectedAccepted = 256 / bodyBytes;

        // Keep OkHttp's local receive storage while advertising zero wire credit.
        peer.connection.getWriter().settings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 0));
        peer.connection.writePingAndAwaitPong();
        List<Http2Stream> rejected = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            rejected.add(executorRejection ? peer.request("/rejected", null) : peer.openUpload("/rejected", "application/octet-stream", 2));
        }
        peer.connection.writePingAndAwaitPong();

        long resetDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        long resetCount;
        do {
            resetCount = rejected.stream().filter(stream -> stream.getErrorCode$okhttp() != null).count();
            if (resetCount >= rejected.size() - expectedAccepted) {
                break;
            }

            Thread.sleep(5);
        } while (System.nanoTime() < resetDeadline);
        assertEquals(rejected.size() - expectedAccepted, resetCount, "rejections bypassed the output budget or failed to return capacity");

        if (!cancel) {
            peer.connection.getWriter().settings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 65535));
            peer.connection.writePingAndAwaitPong();
        }

        int receivedBytes = 0;
        for (Http2Stream stream : rejected) {
            if (stream.getErrorCode$okhttp() != null) {
                assertEquals(ErrorCode.CANCEL, stream.getErrorCode$okhttp());
                continue;
            }

            if (!cancel) {
                assertEquals(executorRejection ? "503" : "413", stream.takeHeaders().get(":status"));
                try (BufferedSource body = Okio.buffer(stream.getSource())) {
                    String text = body.readUtf8();
                    assertEquals(expectedBody, text);
                    receivedBytes += text.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
                }
            }
            stream.close(ErrorCode.CANCEL, null);
        }
        assertEquals(cancel ? 0 : bodyBytes * expectedAccepted, receivedBytes);
        peer.connection.writePingAndAwaitPong();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialAsyncFailureAfterHeadersResetsOnlyItsStream() throws Exception {
        verifyCommittedAsyncFailure(false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetCancelsDeferredAsyncDispatch() throws Exception {
        verifyAsyncDispatchCancellation(true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetCancelsQueuedAsyncDispatch() throws Exception {
        verifyAsyncDispatchCancellation(false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void deferredAsyncDispatchWithoutResetCompletes() throws Exception {
        verifyAsyncDispatchCancellation(true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void queuedAsyncDispatchWithoutResetCompletes() throws Exception {
        verifyAsyncDispatchCancellation(false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetCompletesAnIdleAsyncOwner() throws Exception {
        verifyIdleAsyncCancellation(false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetWaitsForAnActiveTimeoutListener() throws Exception {
        verifyIdleAsyncCancellation(true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionCloseCompletesAnIdleAsyncOwner() throws Exception {
        verifyIdleAsyncCancellation(false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionCloseWaitsForAnActiveTimeoutListener() throws Exception {
        verifyIdleAsyncCancellation(true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetCancellationSurvivesExecutorRuntimeFailure() throws Exception {
        verifyIdleAsyncCancellation(false, false, new IllegalStateException("cancellation executor failed"));
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetCancellationSurvivesExecutorError() throws Exception {
        verifyIdleAsyncCancellation(false, false, new AssertionError("cancellation executor failed"));
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionCancellationSurvivesExecutorRuntimeFailure() throws Exception {
        verifyIdleAsyncCancellation(false, true, new IllegalStateException("cancellation executor failed"));
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionCancellationSurvivesExecutorError() throws Exception {
        verifyIdleAsyncCancellation(false, true, new AssertionError("cancellation executor failed"));
    }

    private void verifyIdleAsyncCancellation(boolean timeoutListener, boolean closeConnection) throws Exception {
        verifyIdleAsyncCancellation(timeoutListener, closeConnection, null);
    }

    private void verifyIdleAsyncCancellation(boolean timeoutListener, boolean closeConnection, Throwable submissionFailure) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CompletableFuture<net.hasor.neta.channel.NetChannel> accepted = new CompletableFuture<>();
        CompletableFuture<String> retainedBody = new CompletableFuture<>();
        CountDownLatch notifying = new CountDownLatch(1);
        CountDownLatch releaseListener = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(1);
        CountDownLatch connectionClosed = new CountDownLatch(1);
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger fallbacks = new AtomicInteger();
        AtomicReference<Throwable> nextSubmissionFailure = new AtomicReference<>();
        AtomicInteger failedSubmissions = new AtomicInteger();
        // A held application notification owns a worker; leave one for the independent probe.
        int workerCount = timeoutListener ? 2 : 1;
        ThreadPoolExecutor workers = new ThreadPoolExecutor(workerCount, workerCount, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
            @Override
            public void execute(Runnable command) {
                Throwable failure = nextSubmissionFailure.getAndSet(null);
                if (failure != null) {
                    failedSubmissions.incrementAndGet();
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
        NetaHttpServer server = new NetaHttpServer().http2(true).executor(workers).errorHandler((status, message, cause, request, response) -> {
            fallbacks.incrementAndGet();
            response.setStatus(status);
            response.write("unexpected fallback");
        });

        server.addListener(new ServerListener() {
            @Override
            public void onConnectionOpened(long channelId, java.net.SocketAddress remoteAddress) {
                accepted.complete((net.hasor.neta.channel.NetChannel) server.getNetManager().findChannel(channelId));
            }

            @Override
            public void onConnectionClosed(long channelId, java.net.SocketAddress remoteAddress) {
                connectionClosed.countDown();
            }
        });

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.write("available");
            }

            @Override
            protected void doPost(ServletRequest request, ServletResponse response) {
                assertEquals("payload", request.getBodyAsString());
                AsyncContext owner = request.startAsync();
                owner.setTimeout(0);
                owner.addListener(new AsyncListener() {
                    @Override
                    public void onTimeout(AsyncContext context) {
                        notifying.countDown();
                        try {
                            await(releaseListener);
                            retainedBody.complete(request.getBodyAsString());
                        } catch (IOException failure) {
                            retainedBody.completeExceptionally(failure);
                        }
                    }

                    @Override
                    public void onError(AsyncContext context, Throwable cause) {
                        errors.incrementAndGet();
                    }

                    @Override
                    public void onComplete(AsyncContext context) {
                        completions.incrementAndGet();
                        completed.countDown();
                    }
                });
                started.complete(owner);
            }
        });

        try (Peer peer = new Peer(server)) {
            Http2Stream stream = peer.request("/async", "payload");
            AsyncContext owner = started.get(3, TimeUnit.SECONDS);

            try {
                workers.submit(() -> {
                }).get(3, TimeUnit.SECONDS);
                if (timeoutListener) {
                    owner.setTimeout(1);
                    assertTrue(notifying.await(3, TimeUnit.SECONDS));
                }

                nextSubmissionFailure.set(submissionFailure);
                if (closeConnection) {
                    peer.socket.close();
                    assertTrue(connectionClosed.await(3, TimeUnit.SECONDS));
                    // Pipeline close notification precedes the channel's request-cancellation callbacks.
                    accepted.get(3, TimeUnit.SECONDS).close().get(3, TimeUnit.SECONDS);
                } else {
                    stream.close(ErrorCode.CANCEL, null);
                    peer.connection.writePingAndAwaitPong();
                }
                workers.submit(() -> {
                }).get(3, TimeUnit.SECONDS);
                assertEquals(submissionFailure == null ? 0 : 1, failedSubmissions.get());
                if (!closeConnection) {
                    assertAvailable(peer);
                }
                if (timeoutListener) {
                    assertEquals(0, completions.get());

                    releaseListener.countDown();
                    assertEquals("payload", retainedBody.get(3, TimeUnit.SECONDS));
                }

                assertTrue(completed.await(3, TimeUnit.SECONDS), "cancellation must complete its idle async owner");
                assertEquals(1, errors.get());
                assertEquals(1, completions.get());
                assertEquals(0, fallbacks.get(), "a canceled exchange must not invoke an HTTP error page");
                assertTrue(owner.isCompleted());
                assertThrows(IllegalStateException.class, () -> owner.dispatch("/probe"));
            } finally {
                releaseListener.countDown();
                owner.complete();
            }
        } finally {
            releaseListener.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    private void verifyAsyncDispatchCancellation(boolean deferred, boolean cancel) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CompletableFuture<AsyncContext> siblingStarted = new CompletableFuture<>();
        CompletableFuture<String> retainedBody = new CompletableFuture<>();
        CountDownLatch releaseOwner = new CountDownLatch(1);
        CountDownLatch blockerStarted = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(1);
        AtomicInteger targets = new AtomicInteger();
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger completions = new AtomicInteger();
        ThreadPoolExecutor workers = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
        NetaHttpServer server = new NetaHttpServer().http2(true).executor(workers);

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestPath(), "/probe")) {
                    response.write("available");
                } else if (StringUtils.equals(request.getRequestPath(), "/sibling")) {
                    AsyncContext owner = request.startAsync();
                    owner.setTimeout(0);
                    response.write("before");
                    response.flushBuffer();
                    siblingStarted.complete(owner);
                } else if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    targets.incrementAndGet();
                    response.write("delivered:" + request.getBodyAsString());
                } else {
                    assertEquals("payload", request.getBodyAsString());
                    AsyncContext owner = request.startAsync();
                    owner.setTimeout(0);
                    owner.addListener(new AsyncListener() {
                        @Override
                        public void onError(AsyncContext context, Throwable cause) {
                            errors.incrementAndGet();
                        }

                        @Override
                        public void onComplete(AsyncContext context) {
                            completions.incrementAndGet();
                            completed.countDown();
                        }
                    });
                    if (deferred) {
                        owner.dispatch("/target");
                    }
                    started.complete(owner);
                    if (deferred) {
                        await(releaseOwner);
                    }
                    retainedBody.complete(request.getBodyAsString());
                }
            }

            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                doGet(request, response);
            }
        });

        try (Peer peer = new Peer(server)) {
            Http2Stream sibling = peer.request("/sibling", null);
            AsyncContext siblingOwner = siblingStarted.get(3, TimeUnit.SECONDS);
            AsyncContext owner = null;

            try (BufferedSource siblingBody = Okio.buffer(sibling.getSource())) {
                assertEquals("200", sibling.takeHeaders().get(":status"));
                assertEquals("before", siblingBody.readUtf8(6));

                Http2Stream stream = peer.request("/async", "payload");
                owner = started.get(3, TimeUnit.SECONDS);
                if (!deferred) {
                    workers.submit(() -> {
                    }).get(3, TimeUnit.SECONDS);
                    workers.execute(() -> {
                        blockerStarted.countDown();
                        try {
                            await(releaseOwner);
                        } catch (IOException failure) {
                            throw new IllegalStateException(failure);
                        }
                    });
                    assertTrue(blockerStarted.await(3, TimeUnit.SECONDS));

                    owner.dispatch("/target");
                    assertEquals(1, workers.getQueue().size(), "dispatch must be queued behind the held worker");
                }
                if (cancel) {
                    stream.close(ErrorCode.CANCEL, null);
                }
                // RST_STREAM is written synchronously; the following PING confirms frame processing.
                peer.connection.writePingAndAwaitPong();
                assertEquals(0, targets.get());
                if (deferred) {
                    assertEquals(0, completions.get(), "active callback must retain ownership");
                }
                siblingOwner.getResponse().write("after");
                siblingOwner.complete();
                assertEquals("after", siblingBody.readUtf8());

                releaseOwner.countDown();
                workers.submit(() -> {
                }).get(3, TimeUnit.SECONDS);

                assertEquals("payload", retainedBody.get(3, TimeUnit.SECONDS));
                assertEquals(cancel ? 0 : 1, targets.get(), "reset must discard only the canceled dispatch");
                assertTrue(completed.await(3, TimeUnit.SECONDS));
                assertEquals(cancel ? 1 : 0, errors.get());
                assertEquals(1, completions.get());
                assertTrue(owner.isCompleted());
                if (!cancel) {
                    assertEquals("200", stream.takeHeaders().get(":status"));
                    try (BufferedSource response = Okio.buffer(stream.getSource())) {
                        assertEquals("delivered:payload", response.readUtf8());
                    }
                }
                assertAvailable(peer);
            } finally {
                releaseOwner.countDown();
                workers.submit(() -> {
                }).get(3, TimeUnit.SECONDS);
                if (owner != null) {
                    owner.complete();
                }
                siblingOwner.complete();
            }
        } finally {
            releaseOwner.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidResponseHeaderResetsOnlyItsStream() throws Exception {
        verifyEncodingFailure(response -> response.setHeader("X-Invalid", "first\r\nsecond"));
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shortResponseBodyResetsOnlyItsStream() throws Exception {
        verifyEncodingFailure(response -> response.setContentLength(10));
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shortResponseWithRawLengthResetsOnlyItsStream() throws Exception {
        verifyEncodingFailure(response -> response.setHeader("Content-Length", "10"));
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidContentLengthResetsOnlyItsStream() throws Exception {
        verifyEncodingFailure(response -> response.setHeader("Content-Length", "invalid"));
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unicodeHeaderNameResetsOnlyItsStream() throws Exception {
        verifyEncodingFailure(response -> response.setHeader("X-\u212Aey", "invalid"));
    }

    private void verifyEncodingFailure(Consumer<ServletResponse> configure) throws Exception {
        CompletableFuture<AsyncContext> siblingStarted = new CompletableFuture<>();
        CountDownLatch completed = new CountDownLatch(1);
        AtomicInteger completions = new AtomicInteger();
        NetaHttpServer server = new NetaHttpServer().http2(true);

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestPath(), "/probe")) {
                    response.write("available");
                } else if (StringUtils.equals(request.getRequestPath(), "/sibling")) {
                    AsyncContext owner = request.startAsync();
                    owner.setTimeout(0);
                    response.write("before");
                    response.flushBuffer();
                    siblingStarted.complete(owner);
                } else {
                    configure.accept(response);
                    response.write("short");
                    AsyncContext owner = request.startAsync();
                    owner.setTimeout(0);
                    owner.addListener(new AsyncListener() {
                        @Override
                        public void onComplete(AsyncContext context) {
                            completions.incrementAndGet();
                            completed.countDown();
                        }
                    });
                    owner.complete();
                }
            }
        });

        try (Peer peer = new Peer(server)) {
            Http2Stream sibling = peer.request("/sibling", null);
            AsyncContext siblingOwner = siblingStarted.get(3, TimeUnit.SECONDS);

            try (BufferedSource siblingBody = Okio.buffer(sibling.getSource())) {
                assertEquals("200", sibling.takeHeaders().get(":status"));
                assertEquals("before", siblingBody.readUtf8(6));

                Http2Stream failed = peer.request("/invalid", null);
                StreamResetException reset = assertThrows(StreamResetException.class, () -> {
                    failed.takeHeaders();
                    try (BufferedSource body = Okio.buffer(failed.getSource())) {
                        body.readUtf8();
                    }
                });
                assertEquals(ErrorCode.PROTOCOL_ERROR, reset.errorCode);
                assertTrue(completed.await(3, TimeUnit.SECONDS));
                assertEquals(1, completions.get());

                siblingOwner.getResponse().write("after");
                siblingOwner.complete();

                assertEquals("after", siblingBody.readUtf8());
                assertAvailable(peer);
            } finally {
                siblingOwner.complete();
            }
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetDuringErrorFallbackPreservesHandlerOwnership() throws Exception {
        verifyCancellationDuringFallback(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetAfterAsyncCompletionDiscardsFlowBlockedOutput() throws Exception {
        verifyFlowBlockedOutput(true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionCloseAfterAsyncCompletionDiscardsFlowBlockedOutput() throws Exception {
        verifyFlowBlockedOutput(true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void windowRestorationDrainsCompletedAsyncOutput() throws Exception {
        verifyFlowBlockedOutput(false, false);
    }

    private void verifyFlowBlockedOutput(boolean cancel, boolean closeConnection) throws Exception {
        byte[] payload = new byte[128 * 1024];
        for (int i = 0; i < payload.length; i++)
            payload[i] = (byte) i;
        CompletableFuture<AsyncContext> siblingStarted = new CompletableFuture<>();
        CompletableFuture<AsyncContext> queuedStarted = new CompletableFuture<>();
        CountDownLatch ready = new CountDownLatch(1);
        CountDownLatch releaseWriter = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(1);
        CountDownLatch connectionClosed = new CountDownLatch(1);
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger cleaned = new AtomicInteger();
        CountDownLatch cleanupNotified = new CountDownLatch(1);
        NetaHttpServer server = new NetaHttpServer().http2(true);

        server.addListener(new ServerListener() {
            @Override
            public void onConnectionClosed(long channelId, java.net.SocketAddress remoteAddress) {
                connectionClosed.countDown();
            }

            @Override
            public void onRequestCompleted(ServletRequest request, ServletResponse response, long elapsedMillis) {
                if (StringUtils.equals(request.getRequestPath(), "/queued")) {
                    cleaned.incrementAndGet();
                    cleanupNotified.countDown();
                }
            }
        });

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestPath(), "/probe")) {
                    response.write("available");
                } else if (StringUtils.equals(request.getRequestPath(), "/sibling")) {
                    AsyncContext owner = request.startAsync();
                    owner.setTimeout(0);
                    response.write("before");
                    response.flushBuffer();
                    siblingStarted.complete(owner);
                } else {
                    ready.countDown();
                    await(releaseWriter);
                    response.setContentLength(payload.length);
                    response.write(payload);
                    AsyncContext owner = request.startAsync();
                    owner.setTimeout(0);
                    owner.addListener(new AsyncListener() {
                        @Override
                        public void onError(AsyncContext context, Throwable cause) {
                            errors.incrementAndGet();
                        }

                        @Override
                        public void onComplete(AsyncContext context) {
                            completions.incrementAndGet();
                            completed.countDown();
                        }
                    });
                    queuedStarted.complete(owner);
                    owner.complete();
                }
            }
        });

        try (Peer peer = new Peer(server)) {
            Http2Stream sibling = peer.request("/sibling", null);
            AsyncContext siblingOwner = siblingStarted.get(3, TimeUnit.SECONDS);

            try (BufferedSource siblingBody = Okio.buffer(sibling.getSource())) {
                assertEquals("200", sibling.takeHeaders().get(":status"));
                assertEquals("before", siblingBody.readUtf8(6));

                Http2Stream queued = peer.request("/queued", null);
                assertTrue(ready.await(3, TimeUnit.SECONDS));
                // Install zero credit before allowing any response data to reach the encoder.
                peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 0));
                peer.connection.writePingAndAwaitPong();
                releaseWriter.countDown();

                assertEquals("200", queued.takeHeaders().get(":status"));
                assertTrue(completed.await(3, TimeUnit.SECONDS));
                assertTrue(queuedStarted.get(3, TimeUnit.SECONDS).isCompleted());
                assertTrue(queued.isOpen(), "output must remain pending until credit or cancellation");

                if (closeConnection) {
                    peer.socket.close();
                    assertTrue(connectionClosed.await(3, TimeUnit.SECONDS));
                } else {
                    if (cancel) {
                        queued.close(ErrorCode.CANCEL, null);
                        peer.connection.writePingAndAwaitPong();
                    }
                    peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 65535));
                    peer.connection.writePingAndAwaitPong();
                    if (!cancel) {
                        try (BufferedSource body = Okio.buffer(queued.getSource())) {
                            assertArrayEquals(payload, body.readByteArray());
                        }
                    }
                    siblingOwner.getResponse().write("after");
                    siblingOwner.complete();

                    assertEquals("after", siblingBody.readUtf8());
                    assertAvailable(peer);
                }

                assertEquals(0, errors.get());
                assertEquals(1, completions.get());
                assertTrue(cleanupNotified.await(3, TimeUnit.SECONDS));
                assertEquals(1, cleaned.get());
            } finally {
                releaseWriter.countDown();
                siblingOwner.complete();
            }
        } finally {
            releaseWriter.countDown();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void flowBlockedStreamingBatchesReleaseOnCancellation() throws Exception {
        verifyRetainedResponseOutput(true, true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bufferedResponsesReleaseOnCancellationWithoutImplicitCommit() throws Exception {
        verifyRetainedResponseOutput(false, true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bufferedResponsesCommitExactBodiesAndLateHeaders() throws Exception {
        verifyRetainedResponseOutput(false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void responseBufferOverflowLeavesHeadersMutableAndConnectionUsable() throws Exception {
        NetaHttpServer server = new NetaHttpServer().http2(true).responseBufferLimit(257);

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestPath(), "/probe")) {
                    response.write("available");
                    return;
                }

                response.write("a".repeat(256));

                assertThrows(IOException.class, () -> response.write("xy"));
                assertFalse(response.isCommitted());
                assertFalse(response.isStreaming());
                response.setStatus(201);
                response.setHeader("x-after-overflow", "mutable");
                response.getOutputStream().write('z');
                assertThrows(IOException.class, () -> response.getOutputStream().write('!'));
            }
        });

        try (Peer peer = new Peer(server)) {
            for (int i = 0; i < 4; i++) {
                Http2Stream stream = peer.request("/overflow", null);
                var headers = stream.takeHeaders();
                assertEquals("201", headers.get(":status"));
                assertEquals("257", headers.get("content-length"));
                assertEquals("mutable", headers.get("x-after-overflow"));
                try (BufferedSource body = Okio.buffer(stream.getSource())) {
                    assertEquals("a".repeat(256) + "z", body.readUtf8());
                }
            }

            peer.connection.writePingAndAwaitPong();
            assertAvailable(peer);
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unhandledBufferedOverflowUsesErrorHandlerAndPreservesConnection() throws Exception {
        AtomicInteger failures = new AtomicInteger();
        NetaHttpServer server = new NetaHttpServer().http2(true).responseBufferLimit(8).errorHandler((status, message, cause, request, response) -> {
            assertInstanceOf(IOException.class, cause);
            assertFalse(response.isCommitted());
            failures.incrementAndGet();
            response.setStatus(status);
            response.write("error");
        });

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestPath(), "/probe")) {
                    response.write("ok");
                    return;
                }

                if (StringUtils.equals(request.getRequestPath(), "/async")) {
                    request.startAsync().setTimeout(0);
                }
                response.write("original");
                response.write("overflow");
            }
        });

        try (Peer peer = new Peer(server)) {
            for (String path : new String[] { "/sync", "/async", "/probe" }) {
                Http2Stream stream = peer.request(path, null);
                assertEquals(StringUtils.equals(path, "/probe") ? "200" : "500", stream.takeHeaders().get(":status"));
                try (BufferedSource body = Okio.buffer(stream.getSource())) {
                    assertEquals(StringUtils.equals(path, "/probe") ? "ok" : "error", body.readUtf8());
                }
            }
            assertEquals(2, failures.get());

            peer.connection.writePingAndAwaitPong();
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bufferedToStreamingTransitionKeepsZeroWindowCopiesBounded() throws Exception {
        verifyBufferedStreamingTransition(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bufferedToStreamingTransitionReleasesOnReset() throws Exception {
        verifyBufferedStreamingTransition(true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentBufferedTransitionsShareTheConnectionBudget() throws Exception {
        verifyBufferedStreamingTransition(false, 4);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancelledBufferedTransitionsPreserveTheirSiblings() throws Exception {
        verifyBufferedStreamingTransition(true, 4);
    }

    private void verifyBufferedStreamingTransition(boolean cancel) throws Exception {
        verifyBufferedStreamingTransition(cancel, 1);
    }

    private void verifyBufferedStreamingTransition(boolean cancel, int streamCount) throws Exception {
        LiveServletResponseBuffers localBuffers = new LiveServletResponseBuffers();
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long originalBytes = metric.totalActiveBytes();
        long originalAllocations = metric.totalActiveAllocations();
        byte[] expected = new byte[1024 * 1024];

        for (int i = 0; i < expected.length; i++)
            expected[i] = (byte) (i ^ (i >>> 8));
        LinkedBlockingQueue<AsyncContext> owners = new LinkedBlockingQueue<>();
        NetaHttpServer server = new NetaHttpServer().http2(true).responseBufferLimit(expected.length).responseOutputLimits(ResponseOutputLimits.builder().chunkBytes(4096).responsePendingBytes(16384).connectionPendingBytes(32768).writeTimeoutMillis(5000).build());

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestPath(), "/probe")) {
                    response.write("available");
                    return;
                }

                AsyncContext async = request.startAsync();
                async.setTimeout(0);
                response.write(expected);
                owners.add(async);
            }
        });
        ExecutorService producer = Executors.newFixedThreadPool(streamCount * 2);

        try (Peer peer = new Peer(server)) {
            peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 65535));
            peer.connection.writePingAndAwaitPong();
            assertAvailable(peer);
            peer.connection.getWriter().settings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 0));
            peer.connection.writePingAndAwaitPong();

            List<Http2Stream> streams = new ArrayList<>();
            List<AsyncContext> writers = new ArrayList<>();

            for (int i = 0; i < streamCount; i++) {
                streams.add(peer.request("/buffered-" + i, null));
                AsyncContext writer = owners.poll(3, TimeUnit.SECONDS);
                assertNotNull(writer);
                assertFalse(writer.getResponse().isCommitted());
                writers.add(writer);
            }
            peer.connection.writePingAndAwaitPong();
            localBuffers.awaitCount(streamCount);

            long readyBytes = metric.totalActiveBytes();
            List<java.util.concurrent.Future<Throwable>> results = new ArrayList<>();

            for (AsyncContext writer : writers) {
                results.add(producer.submit(() -> {
                    try {
                        writer.getResponse().startStreaming();
                        writer.complete();
                        return null;
                    } catch (Throwable failure) {
                        return failure;
                    }
                }));
            }

            for (Http2Stream stream : streams)
                assertEquals("200", stream.takeHeaders().get(":status"));
            for (var result : results) {
                assertThrows(java.util.concurrent.TimeoutException.class, () -> result.get(100, TimeUnit.MILLISECONDS));
            }
            peer.connection.writePingAndAwaitPong();
            long additionalBytes = metric.totalActiveBytes() - readyBytes;
            System.out.println("BUFFERED_STREAMING_TRANSITION transport=" + this.transport + " cancel=" + cancel + " streams=" + streamCount + " bufferedBytesPerStream=" + expected.length + " additionalTrackedBytes=" + additionalBytes);
            assertTrue(additionalBytes < 128 * 1024, "streaming transition retained a whole-body copy: " + additionalBytes);

            if (cancel) {
                for (int i = 0; i < streamCount; i += 2) {
                    streams.get(i).close(ErrorCode.CANCEL, null);
                    assertInstanceOf(IOException.class, results.get(i).get(3, TimeUnit.SECONDS));
                    AsyncContext writer = writers.get(i);
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);

                    while (!writer.isCompleted() && System.nanoTime() < deadline)
                        Thread.sleep(5);

                    assertTrue(writer.isCompleted());
                }
                localBuffers.awaitCount(streamCount / 2);
                Reference.reachabilityFence(writers);
            }
            peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 65535));
            peer.connection.writePingAndAwaitPong();

            List<java.util.concurrent.Future<?>> readers = new ArrayList<>();
            for (int i = 0; i < streamCount; i++) {
                if (cancel && i % 2 == 0) {
                    continue;
                }

                Http2Stream stream = streams.get(i);
                readers.add(producer.submit(() -> {
                    try (BufferedSource body = Okio.buffer(stream.getSource())) {
                        assertArrayEquals(expected, body.readByteArray());
                    }
                    return null;
                }));
            }
            for (var reader : readers)
                reader.get(5, TimeUnit.SECONDS);
            for (int i = 0; i < streamCount; i++) {
                if (!cancel || i % 2 != 0) {
                    assertNull(results.get(i).get(3, TimeUnit.SECONDS));
                }
            }
            assertAvailable(peer);
        } finally {
            producer.shutdownNow();
            assertTrue(producer.awaitTermination(3, TimeUnit.SECONDS));
        }

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline && (originalBytes != metric.totalActiveBytes() || originalAllocations != metric.totalActiveAllocations()))
            Thread.sleep(5);

        assertEquals(originalBytes, metric.totalActiveBytes());
        assertEquals(originalAllocations, metric.totalActiveAllocations());
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void largeStreamingUnicodeWriteResumesFromZeroWindowWithoutTruncation() throws Exception {
        verifyLargeStreamingWrite(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void largeStreamingUnicodeWriteReleasesOnResetWithoutClosingSibling() throws Exception {
        verifyLargeStreamingWrite(true);
    }

    private void verifyLargeStreamingWrite(boolean cancel) throws Exception {
        LiveServletResponseBuffers localBuffers = new LiveServletResponseBuffers();
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long originalBytes = metric.totalActiveBytes();
        long originalAllocations = metric.totalActiveAllocations();
        String text = "x\u4f60\ud83d\ude00\ud800".repeat(1024);
        CompletableFuture<AsyncContext> owner = new CompletableFuture<>();
        NetaHttpServer server = new NetaHttpServer().http2(true).responseBufferLimit(17).responseOutputLimits(ResponseOutputLimits.builder().chunkBytes(7).responsePendingBytes(28).connectionPendingBytes(56).writeTimeoutMillis(5000).build());

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestPath(), "/probe")) {
                    response.write("available");
                    return;
                }

                AsyncContext async = request.startAsync();
                async.setTimeout(0);
                response.startStreaming();
                owner.complete(async);
            }
        });
        ExecutorService producer = Executors.newSingleThreadExecutor();

        try (Peer peer = new Peer(server)) {
            peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 65535));
            peer.connection.writePingAndAwaitPong();

            Http2Stream stream = peer.request("/large", null);
            assertEquals("200", stream.takeHeaders().get(":status"));
            AsyncContext writer = owner.get(3, TimeUnit.SECONDS);
            peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 0));
            peer.connection.writePingAndAwaitPong();
            var result = producer.submit(() -> {
                try {
                    writer.getResponse().write(text);
                    writer.complete();
                    return null;
                } catch (Throwable failure) {
                    return failure;
                }
            });
            assertThrows(java.util.concurrent.TimeoutException.class, () -> result.get(100, TimeUnit.MILLISECONDS));
            peer.connection.writePingAndAwaitPong();

            if (cancel) {
                localBuffers.assertCount(1);
                stream.close(ErrorCode.CANCEL, null);
                assertInstanceOf(IOException.class, result.get(3, TimeUnit.SECONDS));
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (!writer.isCompleted() && System.nanoTime() < deadline)
                    Thread.sleep(5);

                assertTrue(writer.isCompleted());
                localBuffers.awaitCount(0);
                Reference.reachabilityFence(writer);
            } else {
                peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 65535));
                try (BufferedSource body = Okio.buffer(stream.getSource())) {
                    assertArrayEquals(text.getBytes(java.nio.charset.StandardCharsets.UTF_8), body.readByteArray());
                }
                assertNull(result.get(3, TimeUnit.SECONDS));
            }
            peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 65535));
            peer.connection.writePingAndAwaitPong();
            assertAvailable(peer);
        } finally {
            producer.shutdownNow();
            assertTrue(producer.awaitTermination(3, TimeUnit.SECONDS));
        }

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline && (originalBytes != metric.totalActiveBytes() || originalAllocations != metric.totalActiveAllocations()))
            Thread.sleep(5);

        assertEquals(originalBytes, metric.totalActiveBytes());
        assertEquals(originalAllocations, metric.totalActiveAllocations());
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headerAdmissionFailureKeepsNativeHttp2SiblingsAlive() throws Exception {
        LiveServletResponseBuffers localBuffers = new LiveServletResponseBuffers();
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long bytes = metric.totalActiveBytes();
        long allocations = metric.totalActiveAllocations();
        LinkedBlockingQueue<AsyncContext> owners = new LinkedBlockingQueue<>();
        CompletableFuture<net.hasor.neta.channel.NetChannel> accepted = new CompletableFuture<>();
        NetaHttpServer server = new NetaHttpServer().http2(true);
        server.addListener(new ServerListener() {
            @Override
            public void onConnectionOpened(long id, java.net.SocketAddress remote) {
                accepted.complete((net.hasor.neta.channel.NetChannel) server.getNetManager().findChannel(id));
            }
        });

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestPath(), "/probe")) {
                    response.write("available");
                    return;
                }

                AsyncContext owner = request.startAsync();
                owner.setTimeout(0);
                owners.add(owner);
            }
        });

        try (Peer peer = new Peer(server)) {
            assertAvailable(peer);
            Http2Stream first = peer.request("/first", null);
            AsyncContext firstOwner = owners.poll(3, TimeUnit.SECONDS);
            assertNotNull(firstOwner);
            Http2Stream second = peer.request("/second", null);
            AsyncContext secondOwner = owners.poll(3, TimeUnit.SECONDS);
            assertNotNull(secondOwner);
            localBuffers.assertCount(2);
            net.hasor.neta.channel.NetChannel channel = accepted.get(3, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);

            while (channel.getPendingSendBytes() != 0 && System.nanoTime() < deadline)
                Thread.sleep(5);
            try {
                synchronized (channel) {
                    assertEquals(0, channel.getPendingSendBytes());
                    channel.setSendBufferWatermarks(0, 1);
                    firstOwner.getResponse().startStreaming();

                    // Holding the existing send boundary defers native writes, not encoding.
                    assertFalse(channel.isWritable());
                    assertTrue(channel.getPendingSendBytes() > 0);
                    assertThrows(IOException.class, () -> secondOwner.getResponse().startStreaming());
                    assertFalse(channel.isClose());
                }
            } finally {
                long high = ResponseOutputLimits.DEFAULT.getEncodedHighWatermark();
                channel.setSendBufferWatermarks(high / 2, high);
                channel.flush();
            }
            assertEquals("200", first.takeHeaders().get(":status"));

            StreamResetException reset = assertThrows(StreamResetException.class, second::takeHeaders);
            assertEquals(ErrorCode.CANCEL, reset.errorCode);
            deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!secondOwner.isCompleted() && System.nanoTime() < deadline)
                Thread.sleep(5);

            assertTrue(secondOwner.isCompleted());
            localBuffers.awaitCount(1);
            Reference.reachabilityFence(secondOwner);
            firstOwner.getResponse().write("survivor");
            firstOwner.complete();
            try (BufferedSource body = Okio.buffer(first.getSource())) {
                assertEquals("survivor", body.readUtf8());
            }
            peer.connection.writePingAndAwaitPong();
            assertAvailable(peer);
        }

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline && (bytes != metric.totalActiveBytes() || allocations != metric.totalActiveAllocations()))
            Thread.sleep(5);

        assertEquals(bytes, metric.totalActiveBytes());
        assertEquals(allocations, metric.totalActiveAllocations());
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void outputBudgetResumesWithExactBodyAfterWindowUpdate() throws Exception {
        verifyOutputBudget(0);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void outputBudgetWakesBlockedWriterOnStreamCancel() throws Exception {
        verifyOutputBudget(1);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void outputBudgetTimeoutResetsOnlyBlockedStream() throws Exception {
        verifyOutputBudget(2);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void outputBudgetNeverWaitsOnIoExecutor() throws Exception {
        verifyOutputBudget(3);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionOutputBudgetReturnsCancelledSiblingCapacity() throws Exception {
        verifyOutputBudget(4);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void outputBudgetInterruptionPreservesInterruptAndResetsStream() throws Exception {
        verifyOutputBudget(5);
    }

    private void verifyOutputBudget(int mode) throws Exception {
        LiveServletResponseBuffers localBuffers = new LiveServletResponseBuffers();
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long bytes = metric.totalActiveBytes();
        long allocations = metric.totalActiveAllocations();
        LinkedBlockingQueue<AsyncContext> owners = new LinkedBlockingQueue<>();
        NetaHttpServer server = new NetaHttpServer().http2(true).responseOutputLimits(ResponseOutputLimits.builder().chunkBytes(16).responsePendingBytes(64).connectionPendingBytes(96).writeTimeoutMillis(mode == 2 ? 250 : 5000).build());
        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestPath(), "/probe")) {
                    response.write("available");
                    return;
                }

                AsyncContext owner = request.startAsync();
                owner.setTimeout(0);
                response.startStreaming();
                owners.add(owner);
            }
        });
        ExecutorService producer = Executors.newSingleThreadExecutor();

        try (Peer peer = new Peer(server)) {
            peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 65535));
            peer.connection.writePingAndAwaitPong();

            Http2Stream first = peer.request("/first", null);
            assertEquals("200", first.takeHeaders().get(":status"));
            AsyncContext firstOwner = owners.poll(3, TimeUnit.SECONDS);
            assertNotNull(firstOwner);
            Http2Stream second = peer.request("/second", null);
            assertEquals("200", second.takeHeaders().get(":status"));
            AsyncContext secondOwner = owners.poll(3, TimeUnit.SECONDS);
            assertNotNull(secondOwner);
            localBuffers.assertCount(2);
            peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 0));
            peer.connection.writePingAndAwaitPong();
            firstOwner.getResponse().write(new byte[64]);
            firstOwner.getResponse().flushBuffer();
            if (mode == 4) {
                secondOwner.getResponse().write(new byte[32]);
                secondOwner.getResponse().flushBuffer();
            }

            AsyncContext target = mode == 4 ? secondOwner : firstOwner;
            CompletableFuture<Throwable> outcome = new CompletableFuture<>();
            AtomicReference<Thread> writingThread = new AtomicReference<>();
            CountDownLatch entered = new CountDownLatch(1);
            Runnable write = () -> {
                writingThread.set(Thread.currentThread());
                entered.countDown();
                try {
                    if (mode == 3) {
                        assertTrue(net.hasor.neta.channel.NetChannel.isCurrentThreadInIoThread());
                    }
                    target.getResponse().write(new byte[16]);
                    target.getResponse().flushBuffer();
                    outcome.complete(null);
                } catch (Throwable failure) {
                    if (mode == 5 && !Thread.currentThread().isInterrupted()) {
                        outcome.complete(new AssertionError("write cleared interrupt status", failure));
                    } else {
                        outcome.complete(failure);
                    }
                }
            };

            if (mode == 3) {
                ((net.hasor.neta.channel.SoContextService) server.getNetManager().getContext()).getIoExecutor().execute(write);
            } else {
                producer.execute(write);
            }
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            if (mode == 3) {
                assertInstanceOf(IOException.class, outcome.get(1, TimeUnit.SECONDS), "I/O writer waited for the five-second budget timeout");
            } else if (mode == 2) {
                assertInstanceOf(IOException.class, outcome.get(3, TimeUnit.SECONDS));
            } else {
                assertThrows(java.util.concurrent.TimeoutException.class, () -> outcome.get(100, TimeUnit.MILLISECONDS));
                peer.connection.writePingAndAwaitPong();
                if (mode == 5) {
                    writingThread.get().interrupt();
                } else if (mode == 1 || mode == 4) {
                    first.close(ErrorCode.CANCEL, null);
                } else {
                    peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 65535));
                }
                Throwable failure = outcome.get(3, TimeUnit.SECONDS);
                if (mode == 5) {
                    assertInstanceOf(InterruptedIOException.class, failure);
                } else if (mode == 1) {
                    assertInstanceOf(IOException.class, failure);
                } else {
                    assertNull(failure);
                }
            }
            peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 65535));
            peer.connection.writePingAndAwaitPong();

            if (mode != 0) {
                long cleanupDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (!firstOwner.isCompleted() && System.nanoTime() < cleanupDeadline)
                    Thread.sleep(5);

                assertTrue(firstOwner.isCompleted(), "failed stream retained its async request while the connection remained open");
                localBuffers.awaitCount(1);
                Reference.reachabilityFence(firstOwner);
            }

            if (mode == 0) {
                firstOwner.complete();
                try (BufferedSource body = Okio.buffer(first.getSource())) {
                    assertArrayEquals(new byte[80], body.readByteArray());
                }
            } else if (mode == 2 || mode == 3 || mode == 5) {
                try (BufferedSource body = Okio.buffer(first.getSource())) {
                    StreamResetException reset = assertThrows(StreamResetException.class, body::readByteArray);
                    assertEquals(ErrorCode.CANCEL, reset.errorCode);
                }
            }
            secondOwner.complete();
            try (BufferedSource body = Okio.buffer(second.getSource())) {
                assertArrayEquals(new byte[mode == 4 ? 48 : 0], body.readByteArray());
            }
            assertAvailable(peer);
        } finally {
            producer.shutdownNow();
            assertTrue(producer.awaitTermination(3, TimeUnit.SECONDS));
        }

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline && (bytes != metric.totalActiveBytes() || allocations != metric.totalActiveAllocations()))
            Thread.sleep(5);

        assertEquals(bytes, metric.totalActiveBytes());
        assertEquals(allocations, metric.totalActiveAllocations());
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completedResponseBurstsRetainBudgetUntilDataDrains() throws Exception {
        verifyCompletedResponseBudget(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completedResponseBurstsReleaseBudgetOnConnectionClose() throws Exception {
        verifyCompletedResponseBudget(true);
    }

    private void verifyCompletedResponseBudget(boolean closeConnection) throws Exception {
        LiveServletResponseBuffers localBuffers = new LiveServletResponseBuffers();
        TransportBufferProbe staging = new TransportBufferProbe();
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long bytes = metric.totalActiveBytes();
        long allocations = metric.totalActiveAllocations();
        LinkedBlockingQueue<ServletResponse> completed = new LinkedBlockingQueue<>();
        List<ServletResponse> retained = new ArrayList<>();
        CompletableFuture<Long> accepted = new CompletableFuture<>();
        NetConfig network = new NetConfig();
        network.setBufAllocator(staging);
        NetaHttpServer server = new NetaHttpServer(network).http2(true).responseBufferLimit(257).responseOutputLimits(ResponseOutputLimits.builder().chunkBytes(31).responsePendingBytes(127).connectionPendingBytes(508).writeTimeoutMillis(0).build());
        server.addListener(new ServerListener() {
            @Override
            public void onConnectionOpened(long id, java.net.SocketAddress remote) {
                accepted.complete(id);
            }

            @Override
            public void onRequestCompleted(ServletRequest request, ServletResponse response, long elapsedMillis) {
                if (!StringUtils.equals(request.getRequestPath(), "/probe")) {
                    completed.add(response);
                }
            }
        });
        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                String path = request.getRequestPath();
                if (StringUtils.equals(path, "/probe")) {
                    response.write("available");
                } else if (StringUtils.equals(path, "/response-overflow")) {
                    response.write(new byte[128]);
                } else if (StringUtils.equals(path, "/partial-credit")) {
                    response.write(new byte[124]);
                } else if (StringUtils.equals(path, "/credit-exhausted")) {
                    response.write(new byte[1]);
                } else {
                    response.write(completedResponseBody(path));
                }
            }
        });

        try (Peer peer = new Peer(server)) {
            NetChannel channel = assertInstanceOf(NetChannel.class, server.getNetManager().findChannel(accepted.get(3, TimeUnit.SECONDS)));
            peer.connection.writePingAndAwaitPong();
            staging.assertReady(channel, this.transport);
            for (int round = 0; round < 3; round++) {
                // Advertise zero wire credit without shrinking OkHttp's local receive buffer.
                peer.connection.getWriter().settings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 0));
                peer.connection.writePingAndAwaitPong();
                List<Http2Stream> streams = new ArrayList<>();
                List<String> paths = new ArrayList<>();

                if (round == 0) {
                    // A single response may exceed its own budget while the connection has spare capacity.
                    assertCompletedResponseReset(peer, completed, retained, "/response-overflow");
                }
                for (int i = 0; i < 4; i++) {
                    String path = "/round-" + round + "-stream-" + i;
                    Http2Stream stream = peer.request(path, null);
                    assertEquals("200", stream.takeHeaders().get(":status"));
                    retainCompletedResponse(completed, retained);
                    streams.add(stream);
                    paths.add(path);
                }

                // All four request-completion callbacks ran with their data still held at zero window.
                assertCompletedResponseReset(peer, completed, retained, "/overflow-" + round);
                localBuffers.awaitCount(0);
                peer.connection.writePingAndAwaitPong();
                staging.assertStable("h2-zero-window-round-" + round);
                streams.get(0).close(ErrorCode.CANCEL, null);
                streams.get(1).close(ErrorCode.CANCEL, null);
                peer.connection.writePingAndAwaitPong();
                staging.assertStable("h2-cancelled-siblings-round-" + round);

                for (int i = 0; i < 2; i++) {
                    String path = "/replacement-" + round + "-" + i;
                    Http2Stream stream = peer.request(path, null);
                    assertEquals("200", stream.takeHeaders().get(":status"));
                    retainCompletedResponse(completed, retained);
                    streams.set(i, stream);
                    paths.set(i, path);
                }
                assertCompletedResponseReset(peer, completed, retained, "/credit-exhausted");

                if (closeConnection && round == 2) {
                    CountDownLatch closed = new CountDownLatch(1);
                    channel.onClose(ignored -> closed.countDown());
                    peer.socket.close();
                    assertTrue(closed.await(3, TimeUnit.SECONDS), "native peer close did not finish channel cleanup");
                    break;
                }

                peer.connection.getWriter().settings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 61));
                peer.connection.writePingAndAwaitPong();
                List<BufferedSource> bodies = new ArrayList<>();
                for (int i = 0; i < streams.size(); i++) {
                    BufferedSource body = Okio.buffer(streams.get(i).getSource());
                    bodies.add(body);
                    assertArrayEquals(Arrays.copyOf(completedResponseBody(paths.get(i)), 61), body.readByteArray(61));
                }

                // Four whole 31-byte chunks freed 124 bytes. The next chunk on each stream remains charged.
                peer.connection.getWriter().settings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 0));
                peer.connection.writePingAndAwaitPong();
                Http2Stream admitted = peer.request("/partial-credit", null);
                assertEquals("200", admitted.takeHeaders().get(":status"));
                retainCompletedResponse(completed, retained);
                assertCompletedResponseReset(peer, completed, retained, "/credit-exhausted");
                peer.connection.writePingAndAwaitPong();
                staging.assertStable("h2-partial-credit-round-" + round);

                peer.connection.getWriter().settings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 65535));
                peer.connection.writePingAndAwaitPong();
                for (int i = 0; i < bodies.size(); i++) {
                    try (BufferedSource body = bodies.get(i)) {
                        assertArrayEquals(Arrays.copyOfRange(completedResponseBody(paths.get(i)), 61, 127), body.readByteArray());
                    }
                }
                try (BufferedSource body = Okio.buffer(admitted.getSource())) {
                    assertArrayEquals(new byte[124], body.readByteArray());
                }

                assertAvailable(peer);
                staging.assertStable("h2-drained-round-" + round);
            }
        }

        localBuffers.awaitCount(0);
        Reference.reachabilityFence(retained);
        staging.assertDetached();

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline && (bytes != metric.totalActiveBytes() || allocations != metric.totalActiveAllocations())) {
            Thread.sleep(5);
        }

        assertEquals(bytes, metric.totalActiveBytes());
        assertEquals(allocations, metric.totalActiveAllocations());
    }

    private static void assertCompletedResponseReset(Peer peer, BlockingQueue<ServletResponse> completed, List<ServletResponse> retained, String path) throws Exception {
        Http2Stream stream = peer.request(path, null);
        retainCompletedResponse(completed, retained);
        try (BufferedSource body = Okio.buffer(stream.getSource())) {
            assertEquals(ErrorCode.CANCEL, assertThrows(StreamResetException.class, body::readByteArray).errorCode);
        }
    }

    private static void retainCompletedResponse(BlockingQueue<ServletResponse> completed, List<ServletResponse> retained) throws InterruptedException {
        ServletResponse response = completed.poll(3, TimeUnit.SECONDS);
        assertNotNull(response, "request did not complete while its output was flow blocked");
        retained.add(response);
    }

    private static byte[] completedResponseBody(String path) {
        byte[] bytes = new byte[127];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) (path.hashCode() + i);
        }
        return bytes;
    }

    private void verifyRetainedResponseOutput(boolean streaming, boolean cancel) throws Exception {
        LiveServletResponseBuffers localBuffers = new LiveServletResponseBuffers();
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long originalBytes = metric.totalActiveBytes();
        long originalAllocations = metric.totalActiveAllocations();
        LinkedBlockingQueue<AsyncContext> owners = new LinkedBlockingQueue<>();
        CountDownLatch completed = new CountDownLatch(4);
        AtomicInteger cancellations = new AtomicInteger();
        NetaHttpServer server = new NetaHttpServer().http2(true).responseBufferLimit(2 * 1024 * 1024).responseOutputLimits(ResponseOutputLimits.builder().responsePendingBytes(2 * 1024 * 1024).connectionPendingBytes(8 * 1024 * 1024).encodedHighWatermark(16 * 1024 * 1024).build());
        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestPath(), "/probe")) {
                    response.write("available");
                    return;
                }

                AsyncContext owner = request.startAsync();
                owner.setTimeout(0);
                owner.addListener(new AsyncListener() {
                    @Override
                    public void onError(AsyncContext context, Throwable cause) {
                        cancellations.incrementAndGet();
                    }

                    @Override
                    public void onComplete(AsyncContext context) {
                        completed.countDown();
                    }
                });
                if (streaming) {
                    response.startStreaming();
                }
                owners.add(owner);
            }
        });

        try (Peer peer = new Peer(server)) {
            // OkHttp snapshots its stream receive-buffer bound at stream creation.
            peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 65535));
            peer.connection.writePingAndAwaitPong();
            List<Http2Stream> streams = new ArrayList<>();
            List<AsyncContext> writers = new ArrayList<>();
            List<java.io.OutputStream> outputs = new ArrayList<>();

            for (int i = 0; i < 4; i++) {
                Http2Stream stream = peer.request("/stream-" + i, null);
                streams.add(stream);
                if (streaming) {
                    assertEquals("200", stream.takeHeaders().get(":status"));
                }
                AsyncContext owner = owners.poll(3, TimeUnit.SECONDS);
                assertNotNull(owner);
                writers.add(owner);
                outputs.add(owner.getResponse().getOutputStream());
            }
            peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 0));
            peer.connection.writePingAndAwaitPong();
            localBuffers.assertCount(writers.size());

            long readyBytes = metric.totalActiveBytes();
            long readyAllocations = metric.totalActiveAllocations();
            byte[] chunk = new byte[16384];
            Arrays.fill(chunk, (byte) 37);
            for (int batch = 1; batch <= 2; batch++) {
                for (int i = 0; i < 64; i++) {
                    for (AsyncContext writer : writers) {
                        writer.getResponse().write(chunk);
                        if (streaming) {
                            writer.getResponse().flushBuffer();
                        }
                    }
                }
                peer.connection.writePingAndAwaitPong();

                long submitted = (long) batch * 4 * 64 * chunk.length;
                for (AsyncContext writer : writers) {
                    ServletResponse response = writer.getResponse();
                    assertEquals(streaming, response.isCommitted());
                    assertEquals(streaming, response.isStreaming());
                }
                localBuffers.assertCount(writers.size());
                System.out.println("RESPONSE_OUTPUT_PRESSURE transport=" + transport + " streaming=" + streaming + " cancel=" + cancel + " submitted=" + submitted + " activeBytesDelta=" + (metric.totalActiveBytes() - readyBytes) + " activeAllocationsDelta=" + (metric.totalActiveAllocations() - readyAllocations));
                for (Http2Stream stream : streams)
                    assertTrue(stream.isOpen());
            }
            if (!streaming) {
                for (AsyncContext writer : writers) {
                    ServletResponse response = writer.getResponse();
                    // The buffered response is exactly at its local limit and can still set headers.
                    assertThrows(IOException.class, () -> response.write(chunk, 0, 1));
                    assertFalse(response.isCommitted());
                    response.setHeader("x-buffered-check", "still-mutable");
                }
            }

            if (cancel) {
                for (Http2Stream stream : streams)
                    stream.close(ErrorCode.CANCEL, null);
            } else {
                for (AsyncContext writer : writers)
                    writer.complete();
                peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 65535));
                byte[] expected = new byte[128 * chunk.length];
                Arrays.fill(expected, (byte) 37);
                for (Http2Stream stream : streams) {
                    var headers = stream.takeHeaders();
                    assertEquals("200", headers.get(":status"));
                    assertEquals("still-mutable", headers.get("x-buffered-check"));
                    assertEquals(Integer.toString(expected.length), headers.get("content-length"));
                    try (BufferedSource body = Okio.buffer(stream.getSource())) {
                        assertArrayEquals(expected, body.readByteArray());
                    }
                }
            }
            peer.connection.writePingAndAwaitPong();

            assertTrue(completed.await(5, TimeUnit.SECONDS), "response writers did not complete");
            assertEquals(cancel ? 4 : 0, cancellations.get());
            localBuffers.awaitCount(0);

            for (AsyncContext writer : writers)
                assertTrue(writer.isCompleted());
            for (int i = 0; i < writers.size(); i++) {
                ServletResponse response = writers.get(i).getResponse();
                java.io.OutputStream output = outputs.get(i);
                assertThrows(IOException.class, () -> response.write("late"));
                assertThrows(IOException.class, () -> response.write(chunk));
                assertThrows(IOException.class, () -> response.write(chunk, 0, 1));
                assertThrows(IOException.class, () -> output.write(1));
                assertThrows(IOException.class, () -> output.write(chunk));
                assertThrows(IOException.class, () -> output.write(chunk, 0, 1));
                assertThrows(IOException.class, output::flush);
                assertThrows(IOException.class, response::flushBuffer);
            }
            Reference.reachabilityFence(outputs);
            Reference.reachabilityFence(writers);
            peer.connection.setSettings(new Settings().set(Settings.INITIAL_WINDOW_SIZE, 65535));
            peer.connection.writePingAndAwaitPong();
            assertAvailable(peer);
        }

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline && (metric.totalActiveBytes() != originalBytes || metric.totalActiveAllocations() != originalAllocations)) {
            Thread.sleep(10);
        }

        assertEquals(originalBytes, metric.totalActiveBytes(), "closed streaming exchanges retain bytes");
        assertEquals(originalAllocations, metric.totalActiveAllocations(), "closed streaming exchanges retain buffers");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void connectionCloseDuringErrorFallbackPreservesHandlerOwnership() throws Exception {
        verifyCancellationDuringFallback(true);
    }

    private void verifyCancellationDuringFallback(boolean closeConnection) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CompletableFuture<String> retainedBody = new CompletableFuture<>();
        CountDownLatch handlerEntered = new CountDownLatch(1);
        CountDownLatch releaseHandler = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(1);
        CountDownLatch connectionClosed = new CountDownLatch(1);
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger fallbacks = new AtomicInteger();
        AtomicInteger cleaned = new AtomicInteger();
        CountDownLatch cleanupNotified = new CountDownLatch(1);
        NetaHttpServer server = new NetaHttpServer().http2(true).errorHandler((status, message, cause, request, response) -> {
            fallbacks.incrementAndGet();
            handlerEntered.countDown();
            await(releaseHandler);
            retainedBody.complete(request.getBodyAsString());
            response.setStatus(status);
            response.write("discarded-after-cancellation");
        });

        server.addListener(new ServerListener() {
            @Override
            public void onConnectionClosed(long channelId, java.net.SocketAddress remoteAddress) {
                connectionClosed.countDown();
            }

            @Override
            public void onRequestCompleted(ServletRequest request, ServletResponse response, long elapsedMillis) {
                if (StringUtils.equals(request.getRequestPath(), "/async")) {
                    cleaned.incrementAndGet();
                    cleanupNotified.countDown();
                }
            }
        });

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.write("available");
            }

            @Override
            protected void doPost(ServletRequest request, ServletResponse response) {
                assertEquals("payload", request.getBodyAsString());
                AsyncContext owner = request.startAsync();
                owner.setTimeout(0);
                owner.addListener(new AsyncListener() {
                    @Override
                    public void onError(AsyncContext context, Throwable cause) {
                        errors.incrementAndGet();
                    }

                    @Override
                    public void onComplete(AsyncContext context) {
                        completions.incrementAndGet();
                        completed.countDown();
                    }
                });
                started.complete(owner);
                throw new IllegalStateException("enter error handler before peer cancellation");
            }
        });

        try (Peer peer = new Peer(server)) {
            Http2Stream failed = peer.request("/async", "payload");
            AsyncContext owner = started.get(3, TimeUnit.SECONDS);

            try {
                assertTrue(handlerEntered.await(3, TimeUnit.SECONDS));
                if (closeConnection) {
                    peer.socket.close();
                    assertTrue(connectionClosed.await(3, TimeUnit.SECONDS));
                } else {
                    failed.close(ErrorCode.CANCEL, null);
                    peer.connection.writePingAndAwaitPong();
                    assertAvailable(peer);
                }

                assertEquals(0, completions.get());
                assertEquals(0, cleaned.get());
                assertThrows(IllegalStateException.class, () -> owner.dispatch("/probe"));

                releaseHandler.countDown();

                assertEquals("payload", retainedBody.get(3, TimeUnit.SECONDS));
                assertTrue(completed.await(3, TimeUnit.SECONDS));
                assertEquals(1, errors.get());
                assertEquals(1, fallbacks.get());
                assertEquals(1, completions.get());
                assertTrue(cleanupNotified.await(3, TimeUnit.SECONDS));
                assertEquals(1, cleaned.get());
                if (!closeConnection) {
                    assertAvailable(peer);
                }
            } finally {
                releaseHandler.countDown();
                owner.complete();
            }
        } finally {
            releaseHandler.countDown();
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void redispatchFailureAfterHeadersResetsOnlyItsStream() throws Exception {
        verifyCommittedAsyncFailure(true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncTimeoutAfterHeadersResetsOnlyItsStream() throws Exception {
        verifyCommittedAsyncFailure(false, true);
    }

    private void verifyCommittedAsyncFailure(boolean redispatch, boolean timeout) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CountDownLatch failAfterPrefix = new CountDownLatch(1);
        CountDownLatch finishSibling = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(1);
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger timeouts = new AtomicInteger();
        AtomicInteger completions = new AtomicInteger();
        NetaHttpServer server = new NetaHttpServer().http2(true);

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestPath(), "/probe")) {
                    response.write("available");
                    return;
                }
                if (StringUtils.equals(request.getRequestPath(), "/sibling")) {
                    response.write("before");
                    response.flushBuffer();
                    await(finishSibling);
                    response.write("after");
                    return;
                }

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
                if (!timeout) {
                    await(failAfterPrefix);
                    throw new IllegalStateException("async failure after headers");
                }
            }
        });

        try (Peer peer = new Peer(server)) {
            Http2Stream sibling = peer.request("/sibling", null);
            assertEquals("200", sibling.takeHeaders().get(":status"));
            try (BufferedSource siblingBody = Okio.buffer(sibling.getSource())) {
                assertEquals("before", siblingBody.readUtf8(6));

                Http2Stream failed = peer.request("/async", null);
                AsyncContext context = started.get(3, TimeUnit.SECONDS);

                try {
                    assertEquals("200", failed.takeHeaders().get(":status"));
                    try (BufferedSource body = Okio.buffer(failed.getSource())) {
                        assertEquals("prefix", body.readUtf8(6));
                        if (timeout) {
                            context.setTimeout(1);
                        } else {
                            failAfterPrefix.countDown();
                        }
                        StreamResetException reset = assertThrows(StreamResetException.class, body::readUtf8);
                        assertEquals(ErrorCode.INTERNAL_ERROR, reset.errorCode);
                    }

                    assertTrue(completed.await(3, TimeUnit.SECONDS));
                    assertEquals(timeout ? 0 : 1, errors.get());
                    assertEquals(timeout ? 1 : 0, timeouts.get());
                    assertEquals(1, completions.get());
                    assertTrue(context.isCompleted());
                } finally {
                    failAfterPrefix.countDown();
                    context.complete();
                }

                finishSibling.countDown();
                assertEquals("after", siblingBody.readUtf8());
            }
            assertAvailable(peer);
        } finally {
            failAfterPrefix.countDown();
            finishSibling.countDown();
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedBodyResetsOnlyItsStream() throws Exception {
        verifyFailure(Failure.MALFORMED_BODY);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void applicationFailureResetsOnlyItsStream() throws Exception {
        verifyFailure(Failure.APPLICATION);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void errorHandlerFailureBeforeHeadersResetsOnlyItsStream() throws Exception {
        verifyFailure(Failure.ERROR_HANDLER_BEFORE_HEADERS);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void errorHandlerFailureAfterHeadersResetsOnlyItsStream() throws Exception {
        verifyFailure(Failure.ERROR_HANDLER_AFTER_HEADERS);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodyQueueRejectionSuppressesLateServletOutput() throws Exception {
        verifyConnectorRejection(false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void boundedBodyWaitDoesNotBlockPingOrSiblingStreams() throws Exception {
        verifyBodyPressureProgress(false, false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fastBodyRejectionKeepsPingAndSiblingStreamsAvailable() throws Exception {
        verifyBodyPressureProgress(true, false, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void boundedBodyWaitExpiresWithoutNewInputAndKeepsItsConnection() throws Exception {
        verifyBodyPressureProgress(false, true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void boundedBodyStagingRejectsTinyFrameFloodWithoutBlockingItsConnection() throws Exception {
        verifyBodyPressureProgress(false, false, true);
    }

    private void verifyBodyPressureProgress(boolean fastFail, boolean expire, boolean saturate) throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch releaseServlet = new CountDownLatch(1);
        CountDownLatch queueFull = new CountDownLatch(1);
        AtomicReference<Thread> strategyThread = new AtomicReference<>();
        BackpressureStrategy strategy = fastFail ? BackpressureStrategy.FAST_FAIL : BackpressureStrategy.limitedWait(expire ? 500 : 5000);
        NetaHttpServer server = new NetaHttpServer().http2(true).bodyQueueCapacity(1).maxContentLength(0).backpressureStrategy((channel, content) -> {
            strategyThread.set(Thread.currentThread());
            queueFull.countDown();
            return strategy.onQueueFull(channel, content);
        });

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.write("available");
            }

            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                started.countDown();
                await(releaseServlet);
                response.write(request.getBodyAsString());
            }
        });
        ExecutorService probes = Executors.newFixedThreadPool(2);

        try (Peer peer = new Peer(server)) {
            try {
                Http2Stream upload = peer.openUpload("/slow-consumer");
                assertTrue(started.await(3, TimeUnit.SECONDS));
                BufferedSink sink = Okio.buffer(upload.getSink());
                sink.writeUtf8("a").flush();
                sink.writeUtf8("b").flush();
                assertTrue(queueFull.await(3, TimeUnit.SECONDS), "the body queue did not fill");
                if (saturate) {
                    // Bypass the peer's stream sink coalescing so every byte is a distinct DATA frame.
                    for (int i = 0; i < 32; i++) {
                        peer.connection.getWriter().data(false, upload.getId(), new Buffer().writeByte('c'), 1);
                    }
                    peer.connection.getWriter().flush();
                }

                java.util.concurrent.Future<?> ping = probes.submit(() -> {
                    peer.connection.writePingAndAwaitPong();
                    return null;
                });
                java.util.concurrent.Future<?> sibling = probes.submit(() -> {
                    assertAvailable(peer);
                    return null;
                });

                try {
                    ping.get(2, TimeUnit.SECONDS);
                    sibling.get(2, TimeUnit.SECONDS);
                } catch (java.util.concurrent.TimeoutException failure) {
                    Thread waiter = strategyThread.get();
                    System.out.println("Body pressure IO thread: " + waiter.getName() + " " + waiter.getState() + " " + Arrays.toString(waiter.getStackTrace()));
                    throw new AssertionError("body queue retry must not stall HTTP/2 control or sibling progress", failure);
                }
                assertEquals(1, releaseServlet.getCount(), "the consumer has not been released by the test");

                if (fastFail || expire || saturate) {
                    assertEquals("503", upload.takeHeaders().get(":status"));
                    try (BufferedSource body = Okio.buffer(upload.getSource())) {
                        assertEquals("<html><body><h1>503 Service Unavailable</h1></body></html>", body.readUtf8());
                    }
                    assertAvailable(peer);
                } else {
                    sink.close();
                    releaseServlet.countDown();
                    assertEquals("200", upload.takeHeaders().get(":status"));
                    try (BufferedSource body = Okio.buffer(upload.getSource())) {
                        assertEquals("ab", body.readUtf8());
                    }
                }
                assertSame(peer.connection, upload.getConnection());
            } finally {
                releaseServlet.countDown();
            }
        } finally {
            releaseServlet.countDown();
            probes.shutdownNow();
            assertTrue(probes.awaitTermination(5, TimeUnit.SECONDS), "HTTP/2 probe workers did not stop");
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodyLimitRejectionSuppressesLateServletOutput() throws Exception {
        verifyConnectorRejection(false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodyQueueRejectionAfterHeadersResetsOnlyItsStream() throws Exception {
        verifyConnectorRejection(true, false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodyLimitRejectionAfterHeadersResetsOnlyItsStream() throws Exception {
        verifyConnectorRejection(true, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void stoppingUploadAfterACompleteResponseUsesNoError() throws Exception {
        NetaHttpServer server = new NetaHttpServer().http2(true).maxContentLength(1);

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                response.sendError(403, "not accepted");
            }

            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.write("available");
            }
        });

        try (Peer peer = new Peer(server)) {
            Http2Stream stream = peer.openUpload("/early-response");
            assertEquals("403", stream.takeHeaders().get(":status"));
            try (BufferedSource response = Okio.buffer(stream.getSource())) {
                assertEquals("<html><body><h1>403 not accepted</h1></body></html>", response.readUtf8());

                BufferedSink upload = Okio.buffer(stream.getSink());
                upload.writeUtf8("ab").flush();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                synchronized (stream) {
                    while (stream.getErrorCode$okhttp() == null) {
                        long remaining = deadline - System.nanoTime();
                        assertTrue(remaining > 0, "no reset after the upload limit was exceeded");
                        TimeUnit.NANOSECONDS.timedWait(stream, remaining);
                    }
                    assertEquals(ErrorCode.NO_ERROR, stream.getErrorCode$okhttp());
                }

                Http2Stream probe = peer.request("/probe", null);
                assertSame(stream.getConnection(), probe.getConnection());
                assertEquals("200", probe.takeHeaders().get(":status"));
                try (BufferedSource body = Okio.buffer(probe.getSource())) {
                    assertEquals("available", body.readUtf8());
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void stalledRawFormAndMultipartBodiesTimeOutWithoutClosingSiblingStreams() throws Exception {
        CountDownLatch reading = new CountDownLatch(3);
        ConcurrentHashMap<String, CompletableFuture<Throwable>> failures = new ConcurrentHashMap<>();
        String[] paths = { "/raw", "/form", "/multipart" };
        String[] types = { "application/octet-stream", "application/x-www-form-urlencoded", "multipart/form-data; boundary=test" };
        String[] prefixes = { "partial", "field=partial", "--test\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\npartial\r\n--test--\r\n" };

        for (String path : paths) {
            failures.put(path, new CompletableFuture<>());
        }
        NetaHttpServer server = new NetaHttpServer().http2(true).bodyQueueCapacity(2);

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.write("available");
            }

            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                reading.countDown();
                try {
                    if (StringUtils.equals(request.getRequestURI(), "/form")) {
                        request.getParameter("field");
                    } else if (StringUtils.equals(request.getRequestURI(), "/multipart")) {
                        request.getFileUploads();
                    } else {
                        request.getBody();
                    }
                    failures.get(request.getRequestURI()).complete(null);
                    response.write("unexpected-success");
                } catch (RuntimeException failure) {
                    failures.get(request.getRequestURI()).complete(failure);
                    throw failure;
                }
            }
        });

        try (Peer peer = new Peer(server)) {
            List<Http2Stream> uploads = new ArrayList<>();
            for (int i = 0; i < paths.length; i++) {
                Http2Stream stream = peer.openUpload(paths[i], types[i], prefixes[i].length() + 10);
                stream.readTimeout().timeout(45, TimeUnit.SECONDS);
                Okio.buffer(stream.getSink()).writeUtf8(prefixes[i]).flush();
                uploads.add(stream);
            }

            assertTrue(reading.await(5, TimeUnit.SECONDS));
            assertAvailable(peer);

            for (int i = 0; i < paths.length; i++) {
                Http2Stream stream = uploads.get(i);
                okhttp3.Headers headers = stream.takeHeaders();
                assertEquals("408", headers.get(":status"));
                try (BufferedSource body = Okio.buffer(stream.getSource())) {
                    String response = body.readUtf8();
                    assertTrue(response.contains("408 Request Timeout"), response);
                    assertEquals(Integer.toString(response.length()), headers.get("content-length"));
                }
                Throwable failure = failures.get(paths[i]).get(3, TimeUnit.SECONDS);
                assertInstanceOf(HttpProtocolException.class, failure, String.valueOf(failure));
                assertEquals(408, ((HttpProtocolException) failure).status().code());
                assertInstanceOf(SocketTimeoutException.class, failure.getCause(), String.valueOf(failure.getCause()));
            }
            assertAvailable(peer);
        }
    }

    private static void assertAvailable(Peer peer) throws IOException {
        Http2Stream probe = peer.request("/probe", null);
        assertSame(peer.connection, probe.getConnection());
        assertEquals("200", probe.takeHeaders().get(":status"));
        try (BufferedSource body = Okio.buffer(probe.getSource())) {
            assertEquals("available", body.readUtf8());
        }
    }

    private void verifyConnectorRejection(boolean streaming, boolean bodyLimit) throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch releaseServlet = new CountDownLatch(1);
        CountDownLatch lateOutput = new CountDownLatch(1);
        NetaHttpServer server = new NetaHttpServer().http2(true).bodyQueueCapacity(1).maxContentLength(bodyLimit ? 1 : 0).backpressureStrategy(BackpressureStrategy.FAST_FAIL);

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                response.write("available");
            }

            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                if (streaming) {
                    response.write("prefix");
                    response.flushBuffer();
                }
                started.countDown();
                await(releaseServlet);
                try {
                    response.write("late-success");
                    response.flushBuffer();
                    request.getBody();
                } finally {
                    lateOutput.countDown();
                }
            }
        });

        try (Peer peer = new Peer(server)) {
            Http2Stream stream = peer.openUpload("/rejected");
            assertTrue(started.await(3, TimeUnit.SECONDS));
            try (BufferedSource response = Okio.buffer(stream.getSource())) {
                if (streaming) {
                    assertEquals("200", stream.takeHeaders().get(":status"));
                    assertEquals("prefix", response.readUtf8(6));
                }

                BufferedSink upload = Okio.buffer(stream.getSink());
                upload.writeUtf8("a").flush();
                upload.writeUtf8("b").flush();
                if (streaming) {
                    StreamResetException reset = assertThrows(StreamResetException.class, response::readUtf8);
                    assertEquals(ErrorCode.CANCEL, reset.errorCode);
                } else {
                    int code = bodyLimit ? 413 : 503;
                    assertEquals(Integer.toString(code), stream.takeHeaders().get(":status"));
                    assertEquals("<html><body><h1>" + code + (bodyLimit ? " Payload Too Large" : " Service Unavailable") + "</h1></body></html>", response.readUtf8());
                }

                releaseServlet.countDown();
                assertTrue(lateOutput.await(3, TimeUnit.SECONDS));
                Http2Stream probe = peer.request("/probe", null);
                assertSame(stream.getConnection(), probe.getConnection());
                assertEquals("200", probe.takeHeaders().get(":status"));
                try (BufferedSource probeBody = Okio.buffer(probe.getSource())) {
                    assertEquals("available", probeBody.readUtf8());
                }
            }
        } finally {
            releaseServlet.countDown();
        }
    }

    private void verifyFailure(Failure failure) throws Exception {
        LiveServletResponseBuffers localBuffers = new LiveServletResponseBuffers();
        CountDownLatch failAfterPrefix = new CountDownLatch(1);
        CountDownLatch finishSibling = new CountDownLatch(1);
        CompletableFuture<ServletResponse> failedResponse = new CompletableFuture<>();
        AtomicReference<java.io.OutputStream> capturedOutput = new AtomicReference<>();
        ExecutorService workers = Executors.newFixedThreadPool(2);
        NetaHttpServer server = new NetaHttpServer().http2(true).executor(workers);

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestURI(), "/sibling")) {
                    response.write("ready");
                    response.flushBuffer();
                    await(finishSibling);
                    response.write("continuing");
                } else {
                    response.write("available");
                }
            }

            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                capturedOutput.set(response.getOutputStream());
                failedResponse.complete(response);
                if (failure == Failure.ERROR_HANDLER_BEFORE_HEADERS || failure == Failure.ERROR_HANDLER_AFTER_HEADERS) {
                    throw new IllegalStateException("invoke the failing error handler");
                }

                response.write("prefix");
                response.flushBuffer();
                await(failAfterPrefix);
                response.write("unsent-before-failure");
                if (failure == Failure.MALFORMED_BODY) {
                    request.getFileUploads();
                } else {
                    throw new IllegalStateException("application failed after visible output");
                }
            }
        });

        if (failure == Failure.ERROR_HANDLER_BEFORE_HEADERS || failure == Failure.ERROR_HANDLER_AFTER_HEADERS) {
            server.errorHandler((code, message, cause, request, response) -> {
                if (failure == Failure.ERROR_HANDLER_AFTER_HEADERS) {
                    response.setStatus(code);
                    response.write("prefix");
                    response.flushBuffer();
                    await(failAfterPrefix);
                }
                response.write("unsent-error-body");
                throw new IOException("error handler failed");
            });
        }

        try (Peer peer = new Peer(server)) {
            Http2Stream sibling = peer.request("/sibling", null);
            assertEquals("200", sibling.takeHeaders().get(":status"));
            try (BufferedSource siblingBody = Okio.buffer(sibling.getSource())) {
                assertEquals("ready", siblingBody.readUtf8(5));
                localBuffers.assertCount(1);

                String body = failure == Failure.MALFORMED_BODY ? "--test-boundary\r\nContent-Disposition: form-data; name=\"field\"\r\n\r\nmissing terminator" : "";
                Http2Stream failed = peer.request("/invalid", body);
                ErrorCode expected = failure == Failure.MALFORMED_BODY ? ErrorCode.CANCEL : ErrorCode.INTERNAL_ERROR;
                if (failure == Failure.ERROR_HANDLER_BEFORE_HEADERS) {
                    StreamResetException reset = assertThrows(StreamResetException.class, failed::takeHeaders);
                    assertEquals(expected, reset.errorCode);
                } else {
                    assertEquals(failure == Failure.ERROR_HANDLER_AFTER_HEADERS ? "500" : "200", failed.takeHeaders().get(":status"));
                    try (BufferedSource failedBody = Okio.buffer(failed.getSource())) {
                        assertEquals("prefix", failedBody.readUtf8(6));
                        failAfterPrefix.countDown();
                        StreamResetException reset = assertThrows(StreamResetException.class, failedBody::readUtf8);
                        assertEquals(expected, reset.errorCode);
                    }
                }
                // One worker still owns the held sibling; this barrier runs after the failed worker returns.
                workers.submit(() -> {
                }).get(3, TimeUnit.SECONDS);
                ServletResponse response = failedResponse.get(3, TimeUnit.SECONDS);
                java.io.OutputStream output = capturedOutput.get();
                localBuffers.awaitCount(1);
                assertThrows(IOException.class, () -> response.write("late"));
                assertThrows(IOException.class, () -> response.write(new byte[] { 1 }));
                assertThrows(IOException.class, () -> response.write(new byte[] { 1, 2 }, 1, 1));
                assertThrows(IOException.class, () -> output.write(1));
                assertThrows(IOException.class, () -> output.write(new byte[] { 1 }));
                assertThrows(IOException.class, () -> output.write(new byte[] { 1, 2 }, 1, 1));
                assertThrows(IOException.class, output::flush);
                assertThrows(IOException.class, response::flushBuffer);
                Reference.reachabilityFence(output);
                Reference.reachabilityFence(response);
                finishSibling.countDown();
                assertEquals("continuing", siblingBody.readUtf8());
            }
            // Direct protocol-engine calls cannot reconnect or retry through a client pool.
            Http2Stream probe = peer.request("/probe", null);
            assertSame(sibling.getConnection(), probe.getConnection());
            assertTrue(probe.getId() > sibling.getId());
            assertEquals("200", probe.takeHeaders().get(":status"));
            try (BufferedSource body = Okio.buffer(probe.getSource())) {
                assertEquals("available", body.readUtf8());
            }
        } finally {
            failAfterPrefix.countDown();
            finishSibling.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    private static void await(CountDownLatch latch) throws IOException {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IOException("peer did not release the servlet");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
    }

    private enum Failure {
        MALFORMED_BODY,
        APPLICATION,
        ERROR_HANDLER_BEFORE_HEADERS,
        ERROR_HANDLER_AFTER_HEADERS
    }

    private final class Peer implements AutoCloseable {
        private final NetaHttpServer  server;
        private final boolean         secure = !StringUtils.equals(transport, "TCP");
        private       Socket          socket;
        private final Http2Connection connection;
        private final int             port;

        private Peer(NetaHttpServer server) throws Exception {
            this.server = server;
            try {
                if (this.secure) {
                    SslConfig ssl = new SslConfig();
                    ssl.setSslContext(tls.server);
                    ssl.setProtocols(new String[] { transport });
                    this.server.ssl(ssl);
                }

                this.port = ServletTestTransport.start(this.server, this.secure).getListenPort();
                this.socket = new Socket();
                this.socket.connect(new InetSocketAddress("localhost", this.port), 5000);
                this.socket.setSoTimeout(5000);

                if (this.secure) {
                    SSLSocket encrypted = (SSLSocket) tls.client.getSocketFactory().createSocket(this.socket, "localhost", this.port, true);
                    this.socket = encrypted;
                    SSLParameters parameters = encrypted.getSSLParameters();
                    parameters.setProtocols(new String[] { transport });
                    parameters.setApplicationProtocols(new String[] { "h2" });
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    encrypted.setSSLParameters(parameters);
                    encrypted.startHandshake();

                    assertEquals(transport, encrypted.getSession().getProtocol());
                    assertEquals("h2", encrypted.getApplicationProtocol());
                }
                this.socket.setSoTimeout(0);
                this.connection = new Http2Connection.Builder(true, TaskRunner.INSTANCE).socket(this.socket, "localhost").build();
                this.connection.start();
            } catch (Throwable e) {
                close();
                throw e;
            }
        }

        private Http2Stream request(String path, String body) throws IOException {
            List<Header> headers = new ArrayList<>(List.of(new Header(":method", body == null ? "GET" : "POST"), new Header(":scheme", this.secure ? "https" : "http"), new Header(":authority", "localhost:" + this.port), new Header(":path", path)));
            if (body != null) {
                headers.add(new Header("content-type", "multipart/form-data; boundary=test-boundary"));
                headers.add(new Header("content-length", Integer.toString(body.length())));
            }

            boolean hasBody = StringUtils.isNotEmpty(body);
            Http2Stream stream = this.connection.newStream(headers, hasBody);
            stream.readTimeout().timeout(5, TimeUnit.SECONDS);
            stream.writeTimeout().timeout(5, TimeUnit.SECONDS);
            if (hasBody) {
                try (BufferedSink sink = Okio.buffer(stream.getSink())) {
                    sink.writeUtf8(body);
                }
            }
            this.connection.flush();
            return stream;
        }

        private Http2Stream openUpload(String path) throws IOException {
            return openUpload(path, null, -1);
        }

        private Http2Stream openUpload(String path, String contentType, int length) throws IOException {
            List<Header> headers = new ArrayList<>(List.of(new Header(":method", "POST"), new Header(":scheme", this.secure ? "https" : "http"), new Header(":authority", "localhost:" + this.port), new Header(":path", path)));
            if (contentType != null) {
                headers.add(new Header("content-type", contentType));
                headers.add(new Header("content-length", Integer.toString(length)));
            }

            Http2Stream stream = this.connection.newStream(headers, true);
            stream.readTimeout().timeout(3, TimeUnit.SECONDS);
            stream.writeTimeout().timeout(3, TimeUnit.SECONDS);
            this.connection.flush();
            return stream;
        }

        @Override
        public void close() throws Exception {
            try {
                if (this.connection != null) {
                    this.connection.close();
                } else if (this.socket != null) {
                    this.socket.close();
                }
            } finally {
                this.server.stop();
            }
        }
    }
}
