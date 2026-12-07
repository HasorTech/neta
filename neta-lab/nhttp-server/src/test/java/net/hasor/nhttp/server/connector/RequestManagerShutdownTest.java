/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import net.hasor.nhttp.server.ResponseOutputLimits;
import net.hasor.nhttp.server.ServerConfig;
import net.hasor.nhttp.server.internal.InternalBodyChannel;
import net.hasor.nhttp.server.internal.RequestContext;
import net.hasor.nhttp.server.internal.RequestManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "borrowedExecutor={0}, version={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class RequestManagerShutdownTest {
    private final boolean     borrowedExecutor;
    private final HttpVersion version;

    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean borrowed : new boolean[] { false, true }) {
            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
                result.add(new Object[] { borrowed, version });
            }
        }

        return result;
    }

    public RequestManagerShutdownTest(boolean borrowedExecutor, HttpVersion version) {
        this.borrowedExecutor = borrowedExecutor;
        this.version = version;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void gracefulShutdownDrainsAcceptedRequestsBeforeStoppingWorkers() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        List<String> handled = new CopyOnWriteArrayList<>();

        try (Harness h = new Harness(ctx -> {
            try {
                if (StringUtils.equals(ctx.httpRequest.uri(), "/first")) {
                    entered.countDown();
                    await(release);
                }
                handled.add(ctx.httpRequest.uri());
            } finally {
                ctx.httpRequest.release();
                ctx.httpHeaders.release();
            }
        })) {
            RequestContext first = h.request("/first");
            RequestContext second = h.request("/second");
            assertTrue(h.requests.tryDispatch(first));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertTrue(h.requests.tryDispatch(second));

            Future<?> shutdown = h.stopper.submit(() -> h.requests.shutdown(5000));
            try {
                assertThrows(TimeoutException.class, () -> shutdown.get(100, TimeUnit.MILLISECONDS), "accepted requests still own their lifecycle");
            } finally {
                release.countDown();
            }
            shutdown.get(3, TimeUnit.SECONDS);

            assertEquals(2, handled.size());
            assertTrue(handled.containsAll(List.of("/first", "/second")));
            if (version.majorVersion() < 2) {
                assertEquals(List.of("/first", "/second"), handled);
            }

            assertEquals(0, h.requests.getActiveCount());
            assertEquals(0, h.payloads.get(0).refCnt());
            assertEquals(0, h.payloads.get(1).refCnt());
            h.assertBorrowedExecutorStillUsable();
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void gracefulShutdownWaitsForAsyncCompletionNotOnlyWorkerReturn() throws Exception {
        CountDownLatch returned = new CountDownLatch(1);
        try (Harness h = new Harness(ctx -> {
            ctx.asyncStarted = true;
            returned.countDown();
        })) {
            RequestContext request = h.request("/async");
            assertTrue(h.requests.tryDispatch(request));
            assertTrue(returned.await(3, TimeUnit.SECONDS));

            Future<?> shutdown = h.stopper.submit(() -> h.requests.shutdown(5000));
            try {
                assertThrows(TimeoutException.class, () -> shutdown.get(100, TimeUnit.MILLISECONDS), "async completion still owns the request");
            } finally {
                request.httpRequest.release();
                request.httpHeaders.release();
                h.requests.releaseSlot(request);
            }
            shutdown.get(3, TimeUnit.SECONDS);

            assertEquals(0, h.requests.getActiveCount());
            assertEquals(0, h.payloads.get(0).refCnt());
            h.assertBorrowedExecutorStillUsable();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shutdownRejectsNewAdmissionWithoutClosingTheBorrowedExecutor() throws Exception {
        try (Harness h = new Harness(ctx -> {
            ctx.httpRequest.release();
            ctx.httpHeaders.release();
        })) {
            h.requests.shutdown(1000);
            RequestContext late = h.request("/late");
            boolean admitted = h.requests.tryDispatch(late);
            if (!admitted) {
                h.requests.reject(late, () -> {
                });
            }

            assertFalse(admitted, "a live borrowed executor must not reopen request admission");
            assertEquals(0, h.requests.getActiveCount());
            assertEquals(0, h.payloads.get(0).refCnt());
            h.assertBorrowedExecutorStillUsable();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shutdownWaitsUntilQueuedBodyOwnershipHasBeenReleased() throws Exception {
        CountDownLatch releasing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ByteBuf payload = ByteBuf.wrap(new byte[] { 1 });

        try (Harness h = new Harness(ctx -> {
            ctx.httpRequest.release();
            ctx.httpHeaders.release();
        })) {
            RequestContext request = h.request("/cleanup", new DefaultLastHttpContent(payload) {
                @Override
                public void release() {
                    releasing.countDown();
                    try {
                        await(release);
                    } finally {
                        super.release();
                    }
                }
            });
            assertTrue(h.requests.tryDispatch(request));
            assertTrue(releasing.await(3, TimeUnit.SECONDS));

            Future<?> stopped = h.stopper.submit(() -> h.requests.shutdown(5000));
            try {
                assertThrows(TimeoutException.class, () -> stopped.get(100, TimeUnit.MILLISECONDS));
                assertEquals(1, payload.refCnt());
            } finally {
                release.countDown();
            }
            stopped.get(3, TimeUnit.SECONDS);

            assertEquals(0, payload.refCnt());
            assertEquals(0, h.requests.getActiveCount());
            h.assertBorrowedExecutorStillUsable();
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void anExpiredGracePeriodDoesNotWaitForeverForAsyncCompletion() throws Exception {
        verifyInterruptedOrExpiredShutdown(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncExecutorRejectionIsReportedToItsCaller() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        try (Harness h = new Harness(ctx -> {
            ctx.asyncStarted = true;
            entered.countDown();
        })) {
            RequestContext request = h.request("/rejected-async");
            assertTrue(h.requests.tryDispatch(request));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            h.requests.shutdown(0);
            if (h.workers != null) {
                h.workers.shutdown();
                assertTrue(h.workers.awaitTermination(3, TimeUnit.SECONDS));
            }
            CompletableFuture<Throwable> failure = new CompletableFuture<>();
            h.requests.executeAsync(request, () -> fail("rejected task ran"), cause -> {
                request.httpRequest.release();
                request.httpHeaders.release();
                h.requests.releaseSlot(request);
                failure.complete(cause);
            });

            assertInstanceOf(RejectedExecutionException.class, failure.get(3, TimeUnit.SECONDS));
            assertEquals(0, h.requests.getActiveCount());
            assertEquals(0, h.payloads.get(0).refCnt());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void anInterruptedShutdownPreservesTheInterruptAndBorrowedExecutor() throws Exception {
        verifyInterruptedOrExpiredShutdown(true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void asyncHandoffWaitsForTheActiveCallback() throws Exception {
        verifyAsyncHandoff(false, false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationDefersAsyncCleanupUntilTheActiveCallbackReturns() throws Exception {
        verifyAsyncHandoff(false, true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedDispatchDefersCleanupUntilTheActiveCallbackReturns() throws Exception {
        verifyAsyncHandoff(true, false);
    }

    private void verifyAsyncHandoff(boolean closeBefore, boolean closeAfter) throws Exception {
        CountDownLatch submitted = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean active = new AtomicBoolean();
        AtomicReference<RequestManager> manager = new AtomicReference<>();
        CompletableFuture<Throwable> result = new CompletableFuture<>();

        try (Harness h = new Harness(ctx -> {
            ctx.asyncStarted = true;
            active.set(true);
            java.util.function.Consumer<Throwable> finish = failure -> {
                boolean concurrent = active.get();
                ctx.httpRequest.release();
                ctx.httpHeaders.release();
                manager.get().releaseSlot(ctx);
                if (concurrent) {
                    result.completeExceptionally(new AssertionError("callback ownership overlapped"));
                } else {
                    result.complete(failure);
                }
            };
            try {
                if (closeBefore) {
                    ctx.channel.closeNow();
                }
                manager.get().executeAsync(ctx, () -> finish.accept(null), finish);
                submitted.countDown();
                await(release);
            } finally {
                active.set(false);
            }
        })) {
            manager.set(h.requests);
            RequestContext request = h.request("/handoff");
            assertTrue(h.requests.tryDispatch(request));
            assertTrue(submitted.await(3, TimeUnit.SECONDS));
            try {
                if (closeAfter) {
                    h.channel.closeNow();
                    h.channel.close().get(3, TimeUnit.SECONDS);
                }
                assertThrows(TimeoutException.class, () -> result.get(100, TimeUnit.MILLISECONDS), "the callback still owns its request");
            } finally {
                release.countDown();
            }
            Throwable failure = result.get(3, TimeUnit.SECONDS);
            if (closeBefore || closeAfter) {
                assertInstanceOf(RejectedExecutionException.class, failure);
            } else {
                assertNull(failure);
            }
            h.requests.shutdown(3000);

            assertEquals(0, h.requests.getActiveCount());
            assertEquals(0, h.payloads.get(0).refCnt());
            h.assertBorrowedExecutorStillUsable();
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void chainedAsyncCallbacksDrainWithoutRecursiveEntry() throws Exception {
        AtomicReference<RequestManager> manager = new AtomicReference<>();
        AtomicInteger count = new AtomicInteger();
        AtomicInteger depth = new AtomicInteger();
        AtomicInteger maximumDepth = new AtomicInteger();
        CompletableFuture<Void> done = new CompletableFuture<>();

        try (Harness h = new Harness(ctx -> {
            ctx.asyncStarted = true;
            AtomicReference<Runnable> callback = new AtomicReference<>();
            callback.set(() -> {
                maximumDepth.accumulateAndGet(depth.incrementAndGet(), Math::max);
                try {
                    if (count.incrementAndGet() < 1000) {
                        manager.get().executeAsync(ctx, callback.get(), done::completeExceptionally);
                    } else {
                        ctx.httpRequest.release();
                        ctx.httpHeaders.release();
                        manager.get().releaseSlot(ctx);
                        done.complete(null);
                    }
                } finally {
                    depth.decrementAndGet();
                }
            });
            manager.get().executeAsync(ctx, callback.get(), done::completeExceptionally);
        })) {
            manager.set(h.requests);
            assertTrue(h.requests.tryDispatch(h.request("/chain")));
            done.get(3, TimeUnit.SECONDS);
            h.requests.shutdown(3000);

            assertEquals(1000, count.get());
            assertEquals(1, maximumDepth.get());
            assertEquals(0, depth.get());
            assertEquals(0, h.requests.getActiveCount());
            assertEquals(0, h.payloads.get(0).refCnt());
            h.assertBorrowedExecutorStillUsable();
        }
    }

    private void verifyInterruptedOrExpiredShutdown(boolean interrupt) throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        try (Harness h = new Harness(ctx -> {
            ctx.asyncStarted = true;
            entered.countDown();
        })) {
            RequestContext request = h.request("/unfinished");
            assertTrue(h.requests.tryDispatch(request));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            AtomicReference<Thread> stopping = new AtomicReference<>();
            Future<Boolean> stopped = h.stopper.submit(() -> {
                stopping.set(Thread.currentThread());
                h.requests.shutdown(interrupt ? 5000 : 1);
                return Thread.currentThread().isInterrupted();
            });

            try {
                if (interrupt) {
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                    boolean waiting = false;

                    while (System.nanoTime() < deadline && !stopped.isDone()) {
                        Thread thread = stopping.get();
                        if (thread != null && thread.getState() == Thread.State.TIMED_WAITING) {
                            for (StackTraceElement frame : thread.getStackTrace()) {
                                waiting |= StringUtils.equals(frame.getClassName(), RequestManager.class.getName()) && StringUtils.equals(frame.getMethodName(), "shutdown");
                            }
                        }
                        if (waiting) {
                            break;
                        }

                        Thread.sleep(1);
                    }
                    assertTrue(waiting, "shutdown never waited for its accepted async request");
                    stopping.get().interrupt();
                }
                assertEquals(interrupt, stopped.get(1, TimeUnit.SECONDS));
                assertEquals(1, h.requests.getActiveCount(), "timeout does not pretend application completion");
                assertEquals(1, h.payloads.get(0).refCnt(), "started async work still owns its body");
                h.assertBorrowedExecutorStillUsable();
            } finally {
                request.httpRequest.release();
                request.httpHeaders.release();
                h.requests.releaseSlot(request);
            }

            assertEquals(0, h.requests.getActiveCount());
            assertEquals(0, h.payloads.get(0).refCnt());
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("request was not released");
            }
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure);
        }
    }

    private final class Harness implements AutoCloseable {
        private final NetManager      network  = new NetManager();
        private final ExecutorService workers  = borrowedExecutor ? Executors.newSingleThreadExecutor() : null;
        private final ExecutorService stopper  = Executors.newSingleThreadExecutor();
        private final List<ByteBuf>   payloads = new ArrayList<>();
        private final RequestManager  requests;
        private final NetChannel      channel;
        private final ProtoContext    context;

        private Harness(RequestManager.RequestHandler handler) throws Exception {
            AtomicReference<ProtoContext> captured = new AtomicReference<>();
            this.channel = this.network.connectSync(new VrtSocketAddress(1), init -> init.addLastDecoder("capture", new ProtoHandler<Object, Object>() {
                @Override
                public void onInit(String name, int size, ProtoContext context) {
                    captured.set(context);
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                    return ProtoStatus.Next;
                }
            }), VrtSoConfig.asServer());
            this.context = captured.get();
            this.requests = new RequestManager(ServerConfig.builder().executor(this.workers).build(), handler);
        }

        private RequestContext request(String path) {
            ByteBuf bytes = ByteBuf.wrap(new byte[] { 1, 2, 3 });
            this.payloads.add(bytes);
            return request(path, new DefaultLastHttpContent(bytes));
        }

        private RequestContext request(String path, HttpContent content) {
            InternalBodyChannel body = new InternalBodyChannel(1, BackpressureStrategy.FAST_FAIL, this.channel);
            assertTrue(body.offer(content));
            return new RequestContext(new DefaultHttpRequest(version, HttpMethod.POST, path), new DefaultHttpHeaders(), body, new HttpResponseSink(this.context, version, -1, ResponseOutputLimits.DEFAULT), this.channel, this.context, false);
        }

        private void assertBorrowedExecutorStillUsable() throws Exception {
            if (this.workers != null) {
                assertFalse(this.workers.isShutdown());
                assertEquals("usable", this.workers.submit(() -> "usable").get(3, TimeUnit.SECONDS));
            }
        }

        @Override
        public void close() throws Exception {
            this.network.shutdown();
            this.requests.shutdown(100);
            this.stopper.shutdownNow();
            if (this.workers != null) {
                this.workers.shutdownNow();
                assertTrue(this.workers.awaitTermination(3, TimeUnit.SECONDS));
            }
            assertTrue(this.stopper.awaitTermination(3, TimeUnit.SECONDS));
        }
    }
}
