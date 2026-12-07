/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import net.hasor.nhttp.server.internal.StreamingServletRequest;
import okhttp3.*;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@Isolated
@ParameterizedClass(autoCloseArguments = false, name = "transport={0}, http2={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class ServletAsyncErrorInteropTest {
    private static ServletInteropTls tls;

    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            cases.add(new Object[] { transport, false });
            cases.add(new Object[] { transport, true });
        }

        return cases;
    }

    private final String  transport;
    private final boolean http2;

    public ServletAsyncErrorInteropTest(String transport, boolean http2) {
        this.transport = transport;
        this.http2 = http2;
    }

    @BeforeAll
    public static void prepareTrust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completedAsyncOwnersLeaveRegistryWithoutWaitingForWatchdog() throws Exception {
        verifyCompletedRegistry(false);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failedAsyncCleanupDoesNotRetainCompletedWatchdogOwners() throws Exception {
        verifyCompletedRegistry(true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void blockedTimeoutListenerDoesNotDelaySiblingTimeout() throws Exception {
        verifySiblingTimeout(true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void returningTimeoutListenerAllowsSiblingTimeout() throws Exception {
        verifySiblingTimeout(false);
    }

    private void verifySiblingTimeout(boolean blockingListener) throws Exception {
        TimeoutListenerGate gate = new TimeoutListenerGate();
        AtomicInteger requests = new AtomicInteger();
        AtomicInteger siblingTimeouts = new AtomicInteger();
        Collection<AsyncContext> owners = new ConcurrentLinkedQueue<>();
        List<Future<Response>> pending = new ArrayList<>();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                boolean held = requests.getAndIncrement() == 0;
                response.write(held ? "held" : "sibling");
                AsyncContext owner = request.startAsync();
                owner.setTimeout(100);
                owner.addListener(held ? gate : new AsyncListener() {
                    @Override
                    public void onTimeout(AsyncContext context) {
                        siblingTimeouts.incrementAndGet();
                        context.complete();
                    }
                });
                owners.add(owner);
            }
        })) {
            // The configured business executor has room for the sibling callback.
            peer.workers.setMaximumPoolSize(2);
            peer.workers.setCorePoolSize(2);
            try {
                if (!blockingListener) {
                    gate.close();
                }
                Future<Response> held = peer.post();
                pending.add(held);
                gate.awaitEntered();
                Future<Response> sibling = peer.post();
                pending.add(sibling);
                try (Response response = sibling.get(4, TimeUnit.SECONDS)) {
                    peer.assertResponse(response, 200, "sibling");
                }
                if (blockingListener) {
                    gate.assertHeld();
                    assertFalse(held.isDone());
                }
                assertEquals(1, siblingTimeouts.get());
                gate.close();
                try (Response response = held.get(3, TimeUnit.SECONDS)) {
                    peer.assertResponse(response, 200, "held");
                }

                if (http2) {
                    for (Connection connection : peer.connections)
                        assertSame(peer.connections.get(0), connection);
                }
            } finally {
                gate.close();
                // Complete both owners if an assertion interrupts their timeout callbacks.
                for (AsyncContext owner : owners)
                    owner.complete();
                for (Future<Response> response : pending)
                    peer.closeResponse(response);
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void liveAsyncRegistrationSurvivesSiblingCompletion() throws Exception {
        BlockingQueue<WeakReference<AsyncContext>> liveOwners = new ArrayBlockingQueue<>(1);
        BlockingQueue<WeakReference<AsyncContext>> completedOwners = new ArrayBlockingQueue<>(1);
        AtomicInteger requests = new AtomicInteger();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                AsyncContext owner = request.startAsync();
                owner.setTimeout(0);
                response.write("complete");
                WeakReference<AsyncContext> reference = new WeakReference<>(owner);
                if (requests.getAndIncrement() == 0) {
                    liveOwners.add(reference);
                } else {
                    completedOwners.add(reference);
                    owner.complete();
                }
            }
        }); ServerWatchdogGate watchdog = new ServerWatchdogGate(peer.openIdleChannel())) {
            WeakReference<AsyncContext> first = verifyLiveSibling(peer, liveOwners, completedOwners);
            awaitCompletedOwnersReleased(List.of(first));
            assertSameHttp2Connection(peer);
        }
    }

    private WeakReference<AsyncContext> verifyLiveSibling(Peer peer, BlockingQueue<WeakReference<AsyncContext>> liveOwners, BlockingQueue<WeakReference<AsyncContext>> completedOwners) throws Exception {
        Future<Response> first = peer.post();
        WeakReference<AsyncContext> active = liveOwners.poll(3, TimeUnit.SECONDS);
        assertNotNull(active, "the first servlet did not start async processing");
        try {
            peer.awaitIdle();
            try (Response response = peer.post().get(5, TimeUnit.SECONDS)) {
                peer.assertResponse(response, 200, "complete");
            }
            peer.awaitIdle();

            WeakReference<AsyncContext> completed = completedOwners.poll(3, TimeUnit.SECONDS);
            assertNotNull(completed);
            awaitCompletedOwnersReleased(List.of(completed));
            AsyncContext live = active.get();
            assertNotNull(live, "the pending response lost its async owner");
            assertFalse(live.isCompleted());
            assertFalse(first.isDone(), "completing the sibling must leave the pending response open");
        } finally {
            AsyncContext live = active.get();
            if (live != null) {
                live.complete();
            }
        }

        try (Response response = first.get(5, TimeUnit.SECONDS)) {
            peer.assertResponse(response, 200, "complete");
        }
        peer.awaitIdle();
        return active;
    }

    private void verifyCompletedRegistry(boolean failingCleanup) throws Exception {
        List<WeakReference<AsyncContext>> owners = new CopyOnWriteArrayList<>();
        AtomicInteger releasedByServlet = new AtomicInteger();
        String value = "v".repeat(4096);

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                assertEquals(value, request.getParameter("field"));
                if (failingCleanup) {
                    releaseCachedBodyPrematurely(request);
                    releasedByServlet.incrementAndGet();
                }
                AsyncContext owner = request.startAsync();
                owners.add(new WeakReference<>(owner));
                response.write("complete");
                owner.complete();
            }
        }); ServerWatchdogGate watchdog = new ServerWatchdogGate(peer.openIdleChannel())) {
            for (int i = 0; i < 16; i++) {
                Request request = new Request.Builder().url(peer.url("/retire-" + i)).post(new FormBody.Builder().add("field", value).build()).build();
                try (Response response = peer.client.newCall(request).execute()) {
                    peer.assertResponse(response, 200, "complete");
                }
            }
            peer.awaitIdle();

            assertEquals(16, owners.size());
            assertEquals(failingCleanup ? 16 : 0, releasedByServlet.get());
            awaitCompletedOwnersReleased(owners);
            assertSameHttp2Connection(peer);
        }
    }

    private void assertSameHttp2Connection(Peer peer) {
        if (http2) {
            for (Connection connection : peer.connections) {
                assertSame(peer.connections.get(0), connection);
            }
        }
    }

    private static void awaitCompletedOwnersReleased(List<WeakReference<AsyncContext>> owners) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
        while (owners.stream().anyMatch(owner -> !owner.refersTo(null)) && System.nanoTime() < deadline) {
            System.gc();
            Thread.sleep(25);
        }

        long retained = owners.stream().filter(owner -> !owner.refersTo(null)).count();
        assertEquals(0, retained, "completed requests are retained while the watchdog is blocked");
    }

    private static ByteBuf releaseCachedBodyPrematurely(ServletRequest request) {
        ByteBuf content = request.getBody();
        assertEquals(1, content.refCnt());
        // The container still owns this cached body. Its later release must encounter refCnt zero.
        assertTrue(content.release());
        assertEquals(0, content.refCnt());
        return content;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void synchronousFailureAfterHeadersTerminatesResponseBody() throws Exception {
        verifySynchronousFailureBody(false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void synchronousErrorHandlerFailureTerminatesResponseBody() throws Exception {
        verifySynchronousFailureBody(true);
    }

    private void verifySynchronousFailureBody(boolean failingErrorHandler) throws Exception {
        LiveServletResponseBuffers buffers = new LiveServletResponseBuffers();
        CompletableFuture<ServletResponse> captured = new CompletableFuture<>();
        AtomicReference<java.io.OutputStream> output = new AtomicReference<>();
        CountDownLatch written = new CountDownLatch(1);
        CountDownLatch checked = new CountDownLatch(1);

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                output.set(response.getOutputStream());
                captured.complete(response);
                response.write("prefix");
                if (!failingErrorHandler) {
                    response.flushBuffer();
                }
                written.countDown();
                try {
                    if (!checked.await(5, TimeUnit.SECONDS)) {
                        throw new IOException("response buffer was not checked");
                    }
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException(failure);
                }

                response.write("unsent");
                throw new IllegalStateException("synchronous failure");
            }
        }, (status, message, cause, request, response) -> {
            response.write("unsent-error-body");
            throw new IOException("error handler failure");
        })) {
            Future<Response> pending = peer.post();
            try {
                assertTrue(written.await(5, TimeUnit.SECONDS));
                buffers.assertCount(1);
                if (failingErrorHandler) {
                    checked.countDown();
                    ExecutionException failure = assertThrows(ExecutionException.class, () -> pending.get(5, TimeUnit.SECONDS));
                    assertInstanceOf(IOException.class, failure.getCause());
                } else {
                    try (Response response = pending.get(5, TimeUnit.SECONDS)) {
                        assertEquals(peer.protocol, response.protocol());
                        if (peer.secure) {
                            assertEquals(transport, response.handshake().tlsVersion().javaName());
                        }

                        assertEquals(200, response.code());
                        assertEquals("prefix", response.body().source().readUtf8(6));
                        checked.countDown();
                        assertThrows(IOException.class, () -> response.body().string());
                    }
                }
            } finally {
                checked.countDown();
            }

            peer.awaitIdle();
            ServletResponse response = captured.get(3, TimeUnit.SECONDS);
            buffers.assertCount(0);
            Reference.reachabilityFence(response);
            assertThrows(IOException.class, () -> response.write("late"));
            assertThrows(IOException.class, () -> output.get().write(1));
            assertThrows(IOException.class, response::flushBuffer);
            // OkHttp retires pooled connections on INTERNAL_ERROR; direct-engine tests verify stream isolation.
            try (Response successor = peer.client.newCall(new Request.Builder().url(peer.url("/probe")).build()).execute()) {
                peer.assertResponse(successor, 200, "available");
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void synchronousCompletionReleasesRequestMetadata() throws Exception {
        verifyMetadataRelease(false, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asynchronousCompletionReleasesRequestMetadata() throws Exception {
        verifyMetadataRelease(true, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failedRequestReleasesRequestMetadata() throws Exception {
        verifyMetadataRelease(false, true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void externalCompletionReleasesRequestMetadata() throws Exception {
        verifyMetadataRelease(true, false, true);
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bodyCleanupExceptionDoesNotRetainConnectionActivity() throws Exception {
        verifyFailedBodyCleanup(false);
        verifyFailedBodyCleanup(true);
    }

    private void verifyFailedBodyCleanup(boolean async) throws Exception {
        AtomicReference<ServletRequest> captured = new AtomicReference<>();
        AtomicReference<ByteBuf> body = new AtomicReference<>();
        CompletableFuture<Void> closed = new CompletableFuture<>();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                captureRequestMetadata(request, captured);
                NetChannel channel = ((StreamingServletRequest) request).getChannel();
                channel.onClose(ignored -> closed.complete(null));

                ByteBuf content = releaseCachedBodyPrematurely(request);
                assertSame(content, request.getBody());
                body.set(content);

                AsyncContext owner = async ? request.startAsync() : null;
                response.write("complete");
                if (owner != null) {
                    owner.complete();
                }
            }
        }, 1500)) {
            try (Response response = peer.post().get(5, TimeUnit.SECONDS)) {
                peer.assertResponse(response, 200, "complete");
            }
            peer.awaitIdle();

            assertEquals(0, body.get().refCnt());
            assertNull(captured.get().getBody(), "cleanup did not detach the failed cached body");
            assertReleasedMetadata(captured.get());

            peer.assertProbe();
            peer.awaitIdle();
            assertEquals(2, peer.connections.size());
            assertSame(peer.connections.get(0), peer.connections.get(1), "cleanup failure replaced the usable connection");

            // A leaked active request prevents the server from evicting this idle connection.
            closed.get(5, TimeUnit.SECONDS);
        }
    }

    private void verifyMetadataRelease(boolean async, boolean fail) throws Exception {
        verifyMetadataRelease(async, fail, false);
    }

    private void verifyMetadataRelease(boolean async, boolean fail, boolean external) throws Exception {
        AtomicReference<ServletRequest> captured = new AtomicReference<>();
        AtomicReference<ByteBuf> body = new AtomicReference<>();
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                captureRequestMetadata(request, captured);
                body.set(request.getBody());
                if (fail) {
                    throw new IllegalStateException("request failed");
                }

                AsyncContext owner = async ? request.startAsync() : null;
                response.write(request.getBodyAsString());
                if (external) {
                    started.complete(owner);
                } else if (owner != null) {
                    owner.complete();
                }
            }
        })) {
            Future<Response> pending = peer.post();
            if (external) {
                AsyncContext owner = started.get(3, TimeUnit.SECONDS);
                peer.awaitIdle();
                owner.complete();
            }
            try (Response response = pending.get(5, TimeUnit.SECONDS)) {
                peer.assertResponse(response, fail ? 500 : 200, fail ? "fallback" : "payload");
            }
            peer.awaitIdle();

            peer.assertProbe();
            assertEquals(0, body.get().refCnt());
            assertReleasedMetadata(captured.get());
        }
    }

    private static void captureRequestMetadata(ServletRequest request, AtomicReference<ServletRequest> captured) {
        assertEquals("/async", request.getRequestURI());
        assertNotNull(request.getHeader("content-type"));
        assertTrue(request.getHeaderNames().iterator().hasNext());
        captured.set(request);
    }

    private static void assertReleasedMetadata(ServletRequest request) {
        assertNotNull(request);
        assertNull(request.getHeader("content-type"), "completed request retained its content type");
        assertFalse(request.getHeaderNames().iterator().hasNext(), "completed request retained its header entries");
        assertNull(request.getRequestURI(), "completed request retained its request target");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completionListenersRetainRequestResourcesDespiteEarlierListenerFailure() throws Exception {
        verifyCompletionListenerLifetime(false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void externalCompletionListenersRetainRequestResourcesDespiteEarlierListenerFailure() throws Exception {
        verifyCompletionListenerLifetime(true);
    }

    private void verifyCompletionListenerLifetime(boolean external) throws Exception {
        AtomicReference<ByteBuf> body = new AtomicReference<>();
        CompletableFuture<Integer> retainedDuringNotification = new CompletableFuture<>();
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        AtomicInteger completions = new AtomicInteger();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                body.set(request.getBody());
                AsyncContext owner = request.startAsync();
                owner.addListener(new AsyncListener() {
                    @Override
                    public void onComplete(AsyncContext context) {
                        completions.incrementAndGet();
                        throw new IllegalStateException("completion listener failed");
                    }
                });
                owner.addListener(new AsyncListener() {
                    @Override
                    public void onComplete(AsyncContext context) {
                        completions.incrementAndGet();
                        retainedDuringNotification.complete(body.get().refCnt());
                    }
                });
                response.write("complete");
                if (external) {
                    started.complete(owner);
                } else {
                    owner.complete();
                }
            }
        })) {
            Future<Response> pending = peer.post();
            if (external) {
                AsyncContext owner = started.get(3, TimeUnit.SECONDS);
                peer.awaitIdle();
                owner.complete();
            }
            try (Response response = pending.get(5, TimeUnit.SECONDS)) {
                peer.assertResponse(response, 200, "complete");
            }
            peer.awaitIdle();

            peer.assertProbe();
            assertEquals(2, completions.get());
            assertEquals(0, body.get().refCnt());
            assertTrue(retainedDuringNotification.get(2, TimeUnit.SECONDS) > 0, "request resources released before completion notification");
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialErrorListenerCanDispatchRecovery() throws Exception {
        verifyRecovery(true, false, 0);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void redispatchErrorListenerCanDispatchRecovery() throws Exception {
        verifyRecovery(false, false, 0);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void errorRecoveryCanStartAnotherCycle() throws Exception {
        verifyRecovery(false, true, 0);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedDispatchCanBeRetriedByItsErrorListener() throws Exception {
        verifyRecovery(false, false, 1);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedRecoveryDoesNotRecursivelyNotifyTheSameCycle() throws Exception {
        verifyRecovery(false, false, 2);
    }

    private void verifyRecovery(boolean initialFailure, boolean newCycle, int rejections) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger recoveries = new AtomicInteger();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    if (!StringUtils.equals(request.getRequestPath(), "/recovered")) {
                        throw new IllegalStateException("redispatch failed");
                    }

                    recoveries.incrementAndGet();
                    AsyncContext next = newCycle ? request.startAsync() : null;
                    response.write("recovered:" + request.getBodyAsString());
                    if (next != null) {
                        next.complete();
                    }
                    return;
                }

                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onError(AsyncContext owner, Throwable cause) {
                        errors.incrementAndGet();
                        owner.dispatch("/recovered");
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
            }
        })) {
            Future<Response> received = peer.post();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);

            try {
                if (!initialFailure) {
                    peer.awaitIdle();
                    peer.workers.rejectNext.set(rejections);
                    context.dispatch("/failed");
                }
                try (Response response = received.get(3, TimeUnit.SECONDS)) {
                    peer.assertResponse(response, rejections == 2 ? 500 : 200, rejections == 2 ? "fallback" : "recovered:payload");
                }
                assertEquals(rejections, peer.workers.rejected.get());
                peer.awaitIdle();

                assertEquals(1, errors.get());
                assertEquals(1, completions.get());
                assertEquals(rejections == 2 ? 0 : 1, recoveries.get());
                assertTrue(context.isCompleted());

                peer.assertProbe();
            } finally {
                context.complete();
                peer.closeResponse(received);
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unhandledAsyncTimeoutReturnsAnError() throws Exception {
        verifyUnhandledTimeout(false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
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

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                request.getBodyAsString();
                response.write("unfinished");
                AsyncContext context = request.startAsync();
                context.setTimeout(1);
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
            response.write("expired:" + request.getBodyAsString());
        })) {
            Future<Response> received = peer.post();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);

            try {
                try (Response response = received.get(3, TimeUnit.SECONDS)) {
                    peer.assertResponse(response, 500, "expired:payload");
                }
                assertTrue(completed.await(3, TimeUnit.SECONDS));
                assertInstanceOf(TimeoutException.class, failure.get(), String.valueOf(failure.get()));
                assertEquals(1, timeouts.get());
                assertEquals(0, errors.get());
                assertEquals(1, completions.get());
                assertTrue(context.isCompleted());

                peer.assertProbe();
            } finally {
                context.complete();
                peer.closeResponse(received);
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialAsyncFailureAfterHeadersAbortsItsResponse() throws Exception {
        verifyCommittedAsyncFailure(false, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void redispatchFailureAfterHeadersAbortsItsResponse() throws Exception {
        verifyCommittedAsyncFailure(true, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncTimeoutAfterHeadersAbortsItsResponse() throws Exception {
        verifyCommittedAsyncFailure(false, true);
    }

    private void verifyCommittedAsyncFailure(boolean redispatch, boolean timeout) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(1);
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger timeouts = new AtomicInteger();
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger errorResponses = new AtomicInteger();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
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
                    try {
                        if (!release.await(3, TimeUnit.SECONDS)) {
                            throw new IOException("peer did not consume prefix");
                        }
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new IOException(failure);
                    }
                    throw new IllegalStateException("async failure after headers");
                }
            }
        }, (status, message, cause, request, response) -> {
            errorResponses.incrementAndGet();
            response.write("unexpected-second-response");
        })) {
            Future<Response> received = peer.post();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);

            try {
                try (Response response = received.get(3, TimeUnit.SECONDS)) {
                    assertEquals(peer.protocol, response.protocol());
                    if (peer.secure) {
                        assertEquals(transport, response.handshake().tlsVersion().javaName());
                    }

                    assertEquals(200, response.code());
                    assertEquals("prefix", response.body().source().readUtf8(6));
                    if (timeout) {
                        context.setTimeout(1);
                    } else {
                        release.countDown();
                    }
                    IOException failure = assertThrows(IOException.class, () -> response.body().string());
                    assertFalse(failure instanceof InterruptedIOException, "abort must not wait for the peer timeout: " + failure);
                }
                assertTrue(completed.await(3, TimeUnit.SECONDS));
                assertEquals(timeout ? 0 : 1, errors.get());
                assertEquals(timeout ? 1 : 0, timeouts.get());
                assertEquals(1, completions.get());
                assertEquals(0, errorResponses.get());
                assertTrue(context.isCompleted());
                // OkHttp may retire a pooled connection after reset; the raw HTTP/2 tests check reuse.
                try (Response response = peer.client.newCall(new Request.Builder().url(peer.url("/probe")).build()).execute()) {
                    peer.assertResponse(response, 200, "available");
                }
            } finally {
                release.countDown();
                context.complete();
                peer.closeResponse(received);
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fallbackErrorHandlerRejectsConcurrentDispatch() throws Exception {
        verifyFallbackOwnership(false, true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fallbackErrorHandlerRetainsOwnershipAfterConcurrentCompletion() throws Exception {
        verifyFallbackOwnership(false, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fallbackAfterRejectionRejectsConcurrentDispatch() throws Exception {
        verifyFallbackOwnership(true, true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fallbackAfterRejectionRetainsOwnershipAfterConcurrentCompletion() throws Exception {
        verifyFallbackOwnership(true, false);
    }

    private void verifyFallbackOwnership(boolean rejection, boolean dispatch) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger recoveries = new AtomicInteger();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    recoveries.incrementAndGet();
                    response.write("unexpected-recovery");
                    return;
                }

                request.getBodyAsString();
                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onError(AsyncContext owner, Throwable cause) {
                        errors.incrementAndGet();
                    }

                    @Override
                    public void onComplete(AsyncContext owner) {
                        completions.incrementAndGet();
                    }
                });
                started.complete(context);
                if (!rejection) {
                    throw new IllegalStateException("initial async failure");
                }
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
            response.write("fallback:" + request.getBodyAsString());
        })) {
            Future<Response> received = peer.post();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);
            Future<?> operation = null;

            try {
                if (rejection) {
                    peer.awaitIdle();
                    peer.workers.rejectNext.set(1);
                    operation = peer.calls.submit(() -> context.dispatch("/failed"));
                }
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                if (dispatch) {
                    assertThrows(IllegalStateException.class, () -> context.dispatch("/recovered"));
                } else {
                    context.complete();
                }

                assertEquals(1, errors.get());
                assertEquals(0, completions.get());
                assertEquals(0, recoveries.get());
                assertThrows(TimeoutException.class, () -> received.get(100, TimeUnit.MILLISECONDS));
                release.countDown();
                if (operation != null) {
                    operation.get(3, TimeUnit.SECONDS);
                }
                try (Response response = received.get(3, TimeUnit.SECONDS)) {
                    peer.assertResponse(response, 500, "fallback:payload");
                }
                peer.awaitIdle();

                assertEquals(rejection ? 1 : 0, peer.workers.rejected.get());
                assertEquals(1, completions.get());
                assertEquals(0, recoveries.get());
                assertTrue(context.isCompleted());

                peer.assertProbe();
            } finally {
                release.countDown();
                context.complete();
                if (operation != null) {
                    operation.get(3, TimeUnit.SECONDS);
                }
                peer.closeResponse(received);
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialFailureReplacesPendingDispatchWithRecovery() throws Exception {
        verifyPendingDispatchFailure(false, true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void newCycleFailureReplacesPendingDispatchWithRecovery() throws Exception {
        verifyPendingDispatchFailure(true, true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialFailureCompletesWithoutRunningPendingDispatch() throws Exception {
        verifyPendingDispatchFailure(false, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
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

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    if (StringUtils.equals(request.getRequestPath(), "/obsolete")) {
                        obsolete.incrementAndGet();
                        response.write("obsolete");
                        return;
                    }
                    if (StringUtils.equals(request.getRequestPath(), "/recovered")) {
                        recoveries.incrementAndGet();
                        response.write("recovered:" + request.getBodyAsString());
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
                                response.write("completed:" + request.getBodyAsString());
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
            Future<Response> received = peer.post();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);

            try {
                try (Response response = received.get(3, TimeUnit.SECONDS)) {
                    peer.assertResponse(response, recover ? 200 : 202, (recover ? "recovered:" : "completed:") + "payload");
                }
                peer.awaitIdle();

                assertEquals(1, errors.get());
                assertSame(failure, notified.get());
                assertEquals(1, completions.get());
                assertEquals(0, obsolete.get());
                assertEquals(recover ? 1 : 0, recoveries.get());
                assertTrue(context.isCompleted());

                peer.assertProbe();
            } finally {
                context.complete();
                peer.closeResponse(received);
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void newCycleNotifiesItsOwnErrorListeners() throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger restarts = new AtomicInteger();
        AtomicInteger completions = new AtomicInteger();
        AtomicReference<AsyncContext> restarted = new AtomicReference<>();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    switch (request.getRequestPath()) {
                        case "/recovered":
                            AsyncContext next = request.startAsync();
                            restarted.set(next);
                            next.setTimeout(0);
                            next.dispatch("/failed-again");
                            return;
                        case "/finished":
                            response.write("recovered-twice:" + request.getBodyAsString());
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
            Future<Response> received = peer.post();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);

            try {
                try (Response response = received.get(3, TimeUnit.SECONDS)) {
                    peer.assertResponse(response, 200, "recovered-twice:payload");
                }
                peer.awaitIdle();

                assertEquals(2, errors.get());
                assertEquals(1, restarts.get());
                assertEquals(1, completions.get());
                assertSame(context, restarted.get());
                assertTrue(context.isCompleted());

                peer.assertProbe();
            } finally {
                context.complete();
                peer.closeResponse(received);
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectionRecoveryWaitsForAllErrorListeners() throws Exception {
        verifyNotificationOwnership(true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectionCompletionWaitsForAllErrorListeners() throws Exception {
        verifyNotificationOwnership(false);
    }

    private void verifyNotificationOwnership(boolean dispatch) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean recovered = new AtomicBoolean();
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger trailingListeners = new AtomicInteger();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                if (request.getDispatcherType() == DispatcherType.ASYNC) {
                    recovered.set(true);
                    response.write("recovered:" + request.getBodyAsString());
                    return;
                }

                AsyncContext context = request.startAsync();
                context.setTimeout(0);
                context.addListener(new AsyncListener() {
                    @Override
                    public void onError(AsyncContext owner, Throwable cause) {
                        try {
                            if (dispatch) {
                                owner.dispatch("/recovered");
                            } else {
                                response.setStatus(202);
                                response.write("completed:" + request.getBodyAsString());
                                owner.complete();
                            }
                            entered.countDown();
                            if (!release.await(5, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("test did not release error notification");
                            }
                        } catch (IOException | InterruptedException failure) {
                            throw new IllegalStateException(failure);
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
                started.complete(context);
            }
        })) {
            Future<Response> received = peer.post();
            AsyncContext context = started.get(3, TimeUnit.SECONDS);

            try {
                peer.awaitIdle();
                peer.workers.rejectNext.set(1);
                Future<?> operation = peer.calls.submit(() -> context.dispatch("/failed"));
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                peer.awaitIdle();

                assertFalse(recovered.get());
                assertEquals(0, completions.get());
                assertThrows(TimeoutException.class, () -> received.get(100, TimeUnit.MILLISECONDS));
                release.countDown();
                operation.get(3, TimeUnit.SECONDS);
                try (Response response = received.get(3, TimeUnit.SECONDS)) {
                    peer.assertResponse(response, dispatch ? 200 : 202, (dispatch ? "recovered:" : "completed:") + "payload");
                }
                peer.awaitIdle();

                assertEquals(1, trailingListeners.get());
                assertEquals(1, completions.get());
                assertTrue(context.isCompleted());

                peer.assertProbe();
            } finally {
                release.countDown();
                context.complete();
                peer.closeResponse(received);
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidResponseHeaderDoesNotLeaveThePeerWaiting() throws Exception {
        verifyEncodingFailure(response -> response.setHeader("X-Invalid", "first\r\nsecond"), false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shortResponseBodyDoesNotLeaveThePeerWaiting() throws Exception {
        verifyEncodingFailure(response -> response.setContentLength(10), false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncInvalidResponseHeaderDoesNotLeaveThePeerWaiting() throws Exception {
        verifyEncodingFailure(response -> response.setHeader("X-Invalid", "first\r\nsecond"), true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncShortResponseBodyDoesNotLeaveThePeerWaiting() throws Exception {
        verifyEncodingFailure(response -> response.setContentLength(10), true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shortResponseWithRawLengthDoesNotLeaveThePeerWaiting() throws Exception {
        verifyEncodingFailure(response -> response.setHeader("Content-Length", "10"), false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncShortResponseWithRawLengthDoesNotLeaveThePeerWaiting() throws Exception {
        verifyEncodingFailure(response -> response.setHeader("Content-Length", "10"), true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidContentLengthDoesNotLeaveThePeerWaiting() throws Exception {
        verifyEncodingFailure(response -> response.setHeader("Content-Length", "invalid"), false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncInvalidContentLengthDoesNotLeaveThePeerWaiting() throws Exception {
        verifyEncodingFailure(response -> response.setHeader("Content-Length", "invalid"), true);
    }

    private void verifyEncodingFailure(Consumer<ServletResponse> configure, boolean async) throws Exception {
        CompletableFuture<AsyncContext> started = new CompletableFuture<>();
        CountDownLatch completed = new CountDownLatch(1);
        AtomicInteger completions = new AtomicInteger();
        AtomicInteger fallbacks = new AtomicInteger();

        try (Peer peer = new Peer(new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                request.getBodyAsString();
                configure.accept(response);
                response.write("short");
                if (async) {
                    AsyncContext owner = request.startAsync();
                    owner.setTimeout(0);
                    owner.addListener(new AsyncListener() {
                        @Override
                        public void onComplete(AsyncContext context) {
                            completions.incrementAndGet();
                            completed.countDown();
                        }
                    });
                    started.complete(owner);
                    owner.complete();
                }
            }
        }, (status, message, cause, request, response) -> {
            fallbacks.incrementAndGet();
            response.setStatus(500);
            response.write("failed");
        })) {
            OkHttpClient bounded = peer.client.newBuilder().readTimeout(2, TimeUnit.SECONDS).callTimeout(3, TimeUnit.SECONDS).build();
            boolean errorResponse = false;
            IOException aborted = null;

            try (Response response = bounded.newCall(new Request.Builder().url(peer.url("/async")).post(RequestBody.create("payload", MediaType.parse("text/plain"))).build()).execute()) {
                assertEquals(peer.protocol, response.protocol());
                if (peer.secure) {
                    assertEquals(transport, response.handshake().tlsVersion().javaName());
                }
                if (response.code() == 500) {
                    errorResponse = true;
                    assertEquals("failed", response.body().string());
                    assertEquals(6, response.body().contentLength());
                } else {
                    assertEquals(200, response.code());
                    response.body().string();
                    fail("invalid encoded response completed successfully");
                }
            } catch (IOException failure) {
                aborted = failure;
            }

            assertTrue(errorResponse || aborted != null, "encoding failure was not reported to the peer");
            assertFalse(aborted instanceof InterruptedIOException, "client timeout is not server-side failure handling: " + aborted);
            assertEquals(errorResponse ? 1 : 0, fallbacks.get());
            if (async) {
                AsyncContext owner = started.get(3, TimeUnit.SECONDS);
                assertTrue(completed.await(3, TimeUnit.SECONDS));
                assertEquals(1, completions.get());
                assertTrue(owner.isCompleted());
            }
            try (Response response = peer.client.newCall(new Request.Builder().url(peer.url("/probe")).build()).execute()) {
                peer.assertResponse(response, 200, "available");
            }
        }
    }

    private static final class RejectingExecutor extends ThreadPoolExecutor {
        private final AtomicInteger rejectNext = new AtomicInteger();
        private final AtomicInteger rejected   = new AtomicInteger();

        private RejectingExecutor() {
            super(1, 1, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
        }

        @Override
        public void execute(Runnable command) {
            if (this.rejectNext.getAndUpdate(value -> Math.max(0, value - 1)) > 0) {
                this.rejected.incrementAndGet();
                throw new RejectedExecutionException("injected worker submission rejection");
            }
            super.execute(command);
        }
    }

    private final class Peer implements AutoCloseable {
        private final RejectingExecutor workers     = new RejectingExecutor();
        private final ExecutorService   calls       = Executors.newFixedThreadPool(2);
        private final NetaHttpServer    server      = new NetaHttpServer().http2(true).executor(this.workers);
        private final List<Connection>  connections = new CopyOnWriteArrayList<>();
        private final boolean           secure      = !StringUtils.equals(transport, "TCP");
        private final Protocol          protocol    = http2 ? (this.secure ? Protocol.HTTP_2 : Protocol.H2_PRIOR_KNOWLEDGE) : Protocol.HTTP_1_1;
        private final OkHttpClient      client;
        private final NetListen         listener;

        private Peer(HttpServlet servlet) throws Exception {
            this(servlet, 60_000);
        }

        private Peer(HttpServlet servlet, long idleTimeoutMillis) throws Exception {
            this(servlet, (status, message, cause, request, response) -> {
                response.setStatus(status);
                response.write("fallback");
            }, idleTimeoutMillis);
        }

        private Peer(HttpServlet servlet, ErrorHandler errorHandler) throws Exception {
            this(servlet, errorHandler, 60_000);
        }

        private Peer(HttpServlet servlet, ErrorHandler errorHandler, long idleTimeoutMillis) throws Exception {
            this.server.connectionIdleTimeout(idleTimeoutMillis);
            this.server.addServlet("/*", servlet);
            this.server.addServlet("/probe", new HttpServlet() {
                @Override
                protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                    response.write("available");
                }
            });
            this.server.errorHandler(errorHandler);
            OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).connectTimeout(3, TimeUnit.SECONDS).readTimeout(8, TimeUnit.SECONDS).callTimeout(10, TimeUnit.SECONDS).eventListener(new EventListener() {
                @Override
                public void connectionAcquired(Call call, Connection connection) {
                    connections.add(connection);
                }
            });
            if (this.secure) {
                SslConfig config = new SslConfig();
                config.setSslContext(tls.server);
                config.setProtocols(new String[] { transport });
                this.server.ssl(config);
                builder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(transport).build())).protocols(http2 ? List.of(Protocol.HTTP_2, Protocol.HTTP_1_1) : List.of(Protocol.HTTP_1_1));
            } else {
                builder.protocols(List.of(this.protocol));
            }
            this.client = builder.build();
            try {
                this.listener = ServletTestTransport.start(this.server, this.secure);
            } catch (Throwable failure) {
                close();
                throw failure;
            }
        }

        private NetChannel openIdleChannel() throws IOException {
            return this.server.getNetManager().connectSync(new VrtSocketAddress(1), this.listener.getInitializer(), VrtSoConfig.asServer());
        }

        private String url(String path) {
            return (this.secure ? "https" : "http") + "://localhost:" + this.listener.getListenPort() + path;
        }

        private Future<Response> post() {
            return this.calls.submit(() -> this.client.newCall(new Request.Builder().url(url("/async")).post(RequestBody.create("payload", MediaType.parse("text/plain"))).build()).execute());
        }

        private void awaitIdle() throws Exception {
            this.workers.submit(() -> {
            }).get(3, TimeUnit.SECONDS);
        }

        private void assertResponse(Response response, int status, String body) throws IOException {
            assertEquals(this.protocol, response.protocol());
            if (this.secure) {
                assertEquals(transport, response.handshake().tlsVersion().javaName());
            }

            assertEquals(status, response.code());
            assertEquals(body, response.body().string());
            assertEquals(body.getBytes(StandardCharsets.UTF_8).length, response.body().contentLength());
        }

        private void assertProbe() throws Exception {
            try (Response response = this.client.newCall(new Request.Builder().url(url("/probe")).build()).execute()) {
                assertResponse(response, 200, "available");
            }
            if (http2) {
                assertEquals(2, this.connections.size());
                assertSame(this.connections.get(0), this.connections.get(1));
            }
        }

        private void closeResponse(Future<Response> response) throws Exception {
            if (response.isDone() && !response.isCancelled()) {
                try (Response ignored = response.get()) {
                }
            }
        }

        @Override
        public void close() throws Exception {
            this.client.dispatcher().cancelAll();
            this.client.connectionPool().evictAll();
            this.client.dispatcher().executorService().shutdownNow();
            this.server.stop();
            this.calls.shutdownNow();
            this.workers.shutdownNow();

            assertTrue(this.calls.awaitTermination(3, TimeUnit.SECONDS));
            assertTrue(this.workers.awaitTermination(3, TimeUnit.SECONDS));
        }
    }
}
