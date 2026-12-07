/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.pipeline;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class PipelineDeferredInputCloseTest extends PipelineInputCloseTestSupport {
    @Test
    @Timeout(10)
    public void sendingFinalReplyDoesNotReenterDeferredInputClose() throws Throwable {
        List<String> order = new ArrayList<>();
        CompletableFuture<Future<?>> reply = new CompletableFuture<>();
        try (Fixture fixture = new Fixture(ctx -> {
            ctx.addLastEncoder("signal-on-reply", (ProtoHandler<ByteBuf, ByteBuf>) (context, src, dst) -> {
                while (src.hasMore() && dst.hasSlot()) {
                    dst.offerMessage(src.takeMessage());
                    TestReceiveEvent.publish(context);
                }
                return ProtoStatus.Next;
            });
            ctx.addLastDecoder("echo", new ProtoHandler<Object, Object>() {
                private CompletableFuture<Void> inputEnd;

                @Override
                public boolean onEvent(ProtoContext context, SoEvent event) {
                    if (event.getData() instanceof SoInputCloseEvent input) {
                        this.inputEnd = input.defer();
                    }
                    return true;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                    if (this.inputEnd == null || this.inputEnd.isDone()) {
                        return ProtoStatus.Next;
                    }

                    // Observe a nested receive without recursively sending more replies.
                    if (!order.isEmpty()) {
                        order.add("reentered");
                        return ProtoStatus.Next;
                    }

                    order.add("begin");
                    reply.complete(context.sendData(ByteBuf.wrap(new byte[] { 1 })));
                    order.add("end");
                    this.inputEnd.complete(null);
                    return ProtoStatus.Next;
                }
            });
        })) {
            fixture.channel.notifyInputClosed();
            reply.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS);

            assertEquals(List.of("begin", "end"), order);
            assertTrue(fixture.channel.isInputClosed());
            assertFalse(fixture.channel.isClose());
        }
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentCompletionAndCloseTerminateBothOperations() throws Throwable {
        for (int iteration = 0; iteration < 20; iteration++) {
            CompletableFuture<CompletableFuture<Void>> notification = new CompletableFuture<>();
            try (Fixture fixture = deferredFixture(notification, new ArrayList<>(), new AtomicInteger())) {
                Future<NetChannel> shutdown = fixture.channel.shutdownInput();
                CompletableFuture<Void> completion = notification.get(3, TimeUnit.SECONDS);
                CountDownLatch start = new CountDownLatch(1);
                Runnable awaitStart = () -> {
                    try {
                        start.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(interrupted);
                    }
                };
                CompletableFuture<Void> finishing = CompletableFuture.runAsync(() -> {
                    awaitStart.run();
                    completion.complete(null);
                });
                CompletableFuture<Void> closing = CompletableFuture.runAsync(() -> {
                    awaitStart.run();
                    fixture.channel.closeNow();
                });

                start.countDown();
                CompletableFuture.allOf(finishing, closing).get(3, TimeUnit.SECONDS);

                assertTrue(shutdown.isDone());
                assertTrue(completion.isDone());
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void producerCompletionRejectsUnreadInput() throws Throwable {
        try (Fixture fixture = new Fixture(ctx -> ctx.addLastDecoder("invalid", (context, src, dst) -> {
            context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
            return ProtoStatus.Next;
        }))) {
            fixture.receive(7);
            assertTrue(fixture.channel.isClose(), "Invalid EOF left the connection stuck instead of reporting failure");
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void consumingInputNotificationDoesNotImplyDeferredFinalization() throws Throwable {
        AtomicInteger downstreamEnds = new AtomicInteger();
        try (Fixture fixture = new Fixture(ctx -> {
            ctx.addLastDecoder("consumer", new ProtoHandler<Object, Object>() {
                @Override
                public boolean onEvent(ProtoContext context, SoEvent event) {
                    return false;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                    while (src.hasMore() && dst.hasSlot())
                        dst.offerMessage(src.takeMessage());
                    return ProtoStatus.Next;
                }
            });
            ctx.addLastDecoder("observer", new ProtoHandler<Object, Object>() {
                @Override
                public boolean onEvent(ProtoContext context, SoEvent event) {
                    if (event.getData() instanceof SoInputCloseEvent) {
                        downstreamEnds.incrementAndGet();
                    }
                    return true;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                    src.skipMessage(src.queueSize());
                    return ProtoStatus.Next;
                }
            });
        })) {
            fixture.channel.shutdownInput().get(3, TimeUnit.SECONDS);
            assertEquals(1, downstreamEnds.get());
            assertFalse(fixture.channel.isClose());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void deferredCompletionResumesEofWithoutAnotherNetworkRead() throws Throwable {
        CompletableFuture<CompletableFuture<Void>> finalization = new CompletableFuture<>();
        List<Integer> values = new ArrayList<>();
        AtomicInteger downstreamEnds = new AtomicInteger();

        try (Fixture fixture = deferredFixture(finalization, values, downstreamEnds)) {
            fixture.receive(7);
            Future<NetChannel> shutdown = fixture.channel.shutdownInput();
            finalization.get(3, TimeUnit.SECONDS);

            assertSame(shutdown, fixture.channel.shutdownInput());
            assertFalse(shutdown.isDone());
            assertEquals(List.of(7), values);
            assertEquals(0, downstreamEnds.get());
            finalization.get(3, TimeUnit.SECONDS).complete(null);
            shutdown.get(3, TimeUnit.SECONDS);

            assertEquals(1, downstreamEnds.get());
            assertFalse(fixture.channel.isClose());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forcedCloseTerminatesDeferredFinalization() throws Throwable {
        CompletableFuture<CompletableFuture<Void>> finalization = new CompletableFuture<>();
        try (Fixture fixture = deferredFixture(finalization, new ArrayList<>(), new AtomicInteger())) {
            Future<NetChannel> shutdown = fixture.channel.shutdownInput();
            finalization.get(3, TimeUnit.SECONDS);
            fixture.channel.closeNow();

            assertTrue(shutdown.isDone());
            assertTrue(finalization.get(3, TimeUnit.SECONDS).isDone());
            assertTrue(finalization.get(3, TimeUnit.SECONDS).isCompletedExceptionally());
        }
    }
}
