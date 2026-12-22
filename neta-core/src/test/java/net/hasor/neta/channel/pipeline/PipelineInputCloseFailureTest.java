/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.pipeline;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class PipelineInputCloseFailureTest extends PipelineInputCloseTestSupport {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failureDuringTheFinalCallbackCannotBecomeSuccessfulEof() throws Throwable {
        CompletableFuture<CompletableFuture<Void>> entered = new CompletableFuture<>();
        SoInputCloseException failure = new SoInputCloseException("Failure during the final callback");

        try (Fixture fixture = new Fixture(ctx -> ctx.addLastDecoder("deferred", new ProtoHandler<Object, Object>() {
            private CompletableFuture<Void> completion;

            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() instanceof SoInputCloseEvent input) {
                    this.completion = input.defer();
                }
                return true;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                src.skipMessage(src.queueSize());
                if (this.completion != null) {
                    // A waiting get() can run the completion callback, which acquires the channel
                    // lock. Only the handler already holding that lock should wait for the result.
                    entered.complete(this.completion);
                    ExecutionException error = assertThrows(ExecutionException.class, () -> this.completion.get(3, TimeUnit.SECONDS));
                    assertSame(failure, error.getCause());
                }
                return ProtoStatus.Next;
            }
        }))) {
            Future<NetChannel> shutdown = fixture.channel.shutdownInput();
            CompletableFuture<Void> completion = entered.get(3, TimeUnit.SECONDS);
            assertTrue(completion.completeExceptionally(failure));
            assertSame(failure, assertThrows(ExecutionException.class, () -> shutdown.get(3, TimeUnit.SECONDS)).getCause());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closingDoesNotWaitForTheCompletionMonitor() throws Throwable {
        CompletableFuture<CompletableFuture<Void>> notification = new CompletableFuture<>();
        try (Fixture fixture = deferredFixture(notification, new ArrayList<>(), new AtomicInteger())) {
            fixture.channel.shutdownInput();
            CompletableFuture<Void> completion = notification.get(3, TimeUnit.SECONDS);
            CountDownLatch held = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Thread holder = new Thread(() -> {
                synchronized (completion) {
                    held.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            holder.setDaemon(true);
            holder.start();
            assertTrue(held.await(3, TimeUnit.SECONDS));
            CompletableFuture<Void> closed = CompletableFuture.runAsync(fixture.channel::closeNow);
            try {
                closed.get(3, TimeUnit.SECONDS);
                assertTrue(completion.isCompletedExceptionally());
            } finally {
                release.countDown();
                holder.join(3000);
                closed.get(3, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationRejectsInputFinalization() throws Throwable {
        CompletableFuture<CompletableFuture<Void>> notification = new CompletableFuture<>();
        try (Fixture fixture = deferredFixture(notification, new ArrayList<>(), new AtomicInteger())) {
            Future<NetChannel> shutdown = fixture.channel.shutdownInput();
            notification.get(3, TimeUnit.SECONDS).cancel(false);
            ExecutionException failure = assertThrows(ExecutionException.class, () -> shutdown.get(3, TimeUnit.SECONDS));
            assertInstanceOf(CancellationException.class, failure.getCause());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receiveFinalizationFailureDoesNotReappearInSendCallbacks() throws Throwable {
        CompletableFuture<CompletableFuture<Void>> finalization = new CompletableFuture<>();
        AtomicInteger sendErrors = new AtomicInteger();

        try (Fixture fixture = new Fixture(ctx -> ctx.addLast("duplex", new ProtoDuplex<Object, Object, Object, Object>() {
            @Override
            public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
                if (isRcv && event.getData() instanceof SoInputCloseEvent input) {
                    finalization.complete(input.defer());
                }
                return true;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<Object> rcvUp, ProtoSndQueue<Object> rcvDown, ProtoRcvQueue<Object> sndUp, ProtoSndQueue<Object> sndDown) {
                if (isRcv) {
                    rcvUp.skipMessage(rcvUp.queueSize());
                } else {
                    sndUp.skipMessage(sndUp.queueSize());
                }
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable error, ProtoExceptionHolder holder) {
                if (!isRcv) {
                    sendErrors.incrementAndGet();
                }
                return ProtoStatus.Next;
            }
        }))) {
            Future<NetChannel> shutdown = fixture.channel.shutdownInput();
            finalization.get(3, TimeUnit.SECONDS).completeExceptionally(new SoInputCloseException("Rejected final input"));
            assertThrows(ExecutionException.class, () -> shutdown.get(3, TimeUnit.SECONDS));

            fixture.channel.close().get(3, TimeUnit.SECONDS);
            assertEquals(0, sendErrors.get(), "Receive failure leaked into the send direction");
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void deferredFailureRetainsItsCause() throws Throwable {
        CompletableFuture<CompletableFuture<Void>> finalization = new CompletableFuture<>();
        try (Fixture fixture = deferredFixture(finalization, new ArrayList<>(), new AtomicInteger())) {
            CompletableFuture<Void> closed = new CompletableFuture<>();
            fixture.channel.onClose(channel -> closed.complete(null));
            Future<NetChannel> shutdown = fixture.channel.shutdownInput();
            finalization.get(3, TimeUnit.SECONDS);
            SoInputCloseException failure = new SoInputCloseException("Rejected final input");
            finalization.get(3, TimeUnit.SECONDS).completeExceptionally(failure);

            assertSame(failure, assertThrows(ExecutionException.class, () -> shutdown.get(3, TimeUnit.SECONDS)).getCause());
            // The input failure is published before the channel starts closing.
            closed.get(3, TimeUnit.SECONDS);
            assertTrue(fixture.channel.isClose());
        }
    }

    @Test
    public void localAbortDoesNotFinishBufferedMessages() throws Throwable {
        Finisher source = new Finisher();
        try (Fixture fixture = new Fixture(ctx -> ctx.addLastDecoder("source", source))) {
            fixture.channel.receiveData(1);
            fixture.channel.closeNow();
            fixture.channel.close().get(5, TimeUnit.SECONDS);
            fixture.channel.notifyInputClosed();
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertEquals(0, source.ends);
        }
    }

    @Test
    public void abortedFinalDrainClosesTheTransport() throws Throwable {
        ProtoHandler<Integer, Integer> abort = new ProtoHandler<Integer, Integer>() {
            private boolean inputClosing;

            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() instanceof SoInputCloseEvent) {
                    ((SoInputCloseEvent) event.getData()).defer();
                    this.inputClosing = true;
                    return false;
                }
                return true;
            }

            private ProtoStatus processMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) throws Throwable {
                if (!this.inputClosing) {
                    return this.processMessage(context, src, dst);
                }
                return ProtoStatus.Abort;
            }
        };

        try (Fixture fixture = new Fixture(ctx -> ctx.addLastDecoder("abort", abort))) {
            fixture.channel.notifyInputClosed();
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertTrue(fixture.channel.isClose());
        }
    }

    @Test
    public void eofFailureDoesNotCallDownstreamSuccessCallback() throws Throwable {
        AtomicInteger ended = new AtomicInteger();
        List<Throwable> errors = new ArrayList<>();
        ProtoHandler<Integer, Integer> truncated = new ProtoHandler<Integer, Integer>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) throws Throwable {
                return ProtoStatus.Next;
            }
        };

        try (Fixture fixture = new Fixture(ctx -> ctx.nextDecoder("partial", truncated).nextDecoder("sink", sink(new ArrayList<>(), ended)))) {
            fixture.channel.subscribe(p -> !p.isSuccess(), p -> errors.add(p.getError()));
            fixture.channel.receiveData(1);
            fixture.channel.notifyInputClosed();
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();

            assertEquals(0, ended.get());
            assertEquals(1, errors.size());
            assertInstanceOf(SoInputCloseException.class, errors.get(0));
        }
    }

    @Test
    public void deferredEofErrorResumesAfterANonFullConsumerDrains() throws Throwable {
        this.verifyDeferredError(false);
    }
}
