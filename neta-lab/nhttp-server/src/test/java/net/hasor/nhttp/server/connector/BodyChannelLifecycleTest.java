/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import net.hasor.nhttp.server.internal.InternalBodyChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class BodyChannelLifecycleTest {
    private final NetManager                manager = new NetManager();
    private final ExecutorService           workers = Executors.newCachedThreadPool();
    private final List<InternalBodyChannel> bodies  = new ArrayList<>();
    private       NetChannel                channel;

    @BeforeEach
    public void openChannel() throws Exception {
        this.channel = this.manager.connectSync(new VrtSocketAddress(1), ctx -> {
        }, VrtSoConfig.asServer());
    }

    @AfterEach
    public void closeResources() throws Exception {
        for (InternalBodyChannel body : this.bodies) {
            body.close();
        }
        this.workers.shutdownNow();
        assertTrue(this.workers.awaitTermination(3, TimeUnit.SECONDS));
        this.manager.shutdown();
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aRetryCannotPublishAfterConcurrentClose() throws Exception {
        verifyCloseDuringStrategy(true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentCloseDoesNotTurnARejectedRetryIntoAnother503() throws Exception {
        verifyCloseDuringStrategy(false);
    }

    private void verifyCloseDuringStrategy(boolean retry) throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        InternalBodyChannel body = body(1, (channel, content) -> {
            entered.countDown();
            await(resume);
            assertEquals(1, content.content().refCnt(), "the pending callback still borrows its chunk");
            return retry ? BackpressureStrategy.Decision.waitFor(1000) : BackpressureStrategy.Decision.reject();
        });
        ByteBuf first = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf second = ByteBuf.wrap(new byte[] { 2 });

        assertTrue(body.offer(new DefaultHttpContent(first)));

        Future<Boolean> offered = this.workers.submit(() -> {
            HttpContent pending = new DefaultHttpContent(second);
            assertEquals(InternalBodyChannel.Admission.READY, body.admit(pending, () -> () -> {
            }));
            return body.offer(pending);
        });
        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            body.close();

            assertEquals(0, first.refCnt());
            assertEquals(1, second.refCnt());
        } finally {
            resume.countDown();
        }

        assertTrue(offered.get(3, TimeUnit.SECONDS), "a closed consumer silently discards later chunks");
        assertEquals(0, second.refCnt(), "a retry left unreachable data in a closed queue");
        assertNull(body.read(0, TimeUnit.MILLISECONDS));
        body.close();
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeWakesAnAlreadyWaitingReader() throws Exception {
        InternalBodyChannel body = body(1, BackpressureStrategy.FAST_FAIL);
        AtomicReference<Thread> reader = new AtomicReference<>();
        Future<HttpContent> pending = this.workers.submit(() -> {
            reader.set(Thread.currentThread());
            return body.read(30, TimeUnit.SECONDS);
        });
        awaitWaiting(reader);
        body.close();

        assertNull(pending.get(1, TimeUnit.SECONDS));
        assertFalse(body.isComplete());
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void readingAfterTheTerminalChunkDoesNotWaitForTheTimeout() throws Exception {
        InternalBodyChannel body = body(1, BackpressureStrategy.FAST_FAIL);
        assertTrue(body.offer(new DefaultLastHttpContent(ByteBuf.EMPTY)));
        HttpContent last = body.read(0, TimeUnit.MILLISECONDS);
        assertNotNull(last);
        last.release();
        assertTrue(body.isComplete());
        Future<HttpContent> pending = this.workers.submit(() -> body.read(30, TimeUnit.SECONDS));
        assertNull(pending.get(1, TimeUnit.SECONDS));
    }

    @Test
    public void readTransfersOwnershipAndCloseCannotInvalidateTheConsumer() throws Exception {
        InternalBodyChannel body = body(2, BackpressureStrategy.FAST_FAIL);
        ByteBuf first = ByteBuf.wrap(new byte[] { 7 });
        ByteBuf second = ByteBuf.wrap(new byte[] { 8 });

        assertTrue(body.offer(new DefaultHttpContent(first)));
        assertTrue(body.offer(new DefaultLastHttpContent(second)));
        HttpContent owned = body.read(0, TimeUnit.MILLISECONDS);
        body.close();

        assertEquals(1, first.refCnt());
        assertEquals(7, owned.content().readByte());
        assertEquals(0, second.refCnt());
        owned.release();
        assertEquals(0, first.refCnt());
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentReadAndCloseTransferOrReleaseEachChunkExactlyOnce() throws Exception {
        verifyReadAndClose(false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentReadAndFailureTransferOrReleaseEachChunkExactlyOnce() throws Exception {
        verifyReadAndClose(true);
    }

    private void verifyReadAndClose(boolean reject) throws Exception {
        for (int round = 0; round < 128; round++) {
            InternalBodyChannel body = body(2, BackpressureStrategy.FAST_FAIL);
            ByteBuf first = ByteBuf.wrap(new byte[] { 7 });
            ByteBuf last = ByteBuf.wrap(new byte[] { 8 });
            first.retain();
            last.retain();
            HttpProtocolException failure = new HttpProtocolException(HttpStatus.SERVICE_UNAVAILABLE, "concurrent rejection");
            HttpContent owned = null;

            try {
                assertTrue(body.offer(new DefaultHttpContent(first)));
                assertTrue(body.offer(new DefaultLastHttpContent(last)));
                CyclicBarrier start = new CyclicBarrier(2);
                Future<HttpContent> read = this.workers.submit(() -> {
                    start.await(3, TimeUnit.SECONDS);
                    try {
                        return body.read(0, TimeUnit.MILLISECONDS);
                    } catch (HttpProtocolException rejected) {
                        assertTrue(reject);
                        assertSame(failure, rejected);
                        return null;
                    }
                });

                Future<?> close = this.workers.submit(() -> {
                    start.await(3, TimeUnit.SECONDS);
                    if (reject) {
                        body.fail(failure);
                    } else {
                        body.close();
                    }
                    return null;
                });
                owned = read.get(3, TimeUnit.SECONDS);
                close.get(3, TimeUnit.SECONDS);
                assertEquals(1, last.refCnt(), "queued terminal ownership must be released");
                if (owned == null) {
                    assertEquals(1, first.refCnt(), "closed queue retained an unconsumed chunk");
                } else {
                    assertSame(first, owned.content());
                    assertEquals(2, first.refCnt(), "close stole the consumer's reference");
                    assertArrayEquals(new byte[] { 7 }, owned.content().asByteArray());
                    owned.release();
                    owned = null;
                    assertEquals(1, first.refCnt());
                }
                if (reject) {
                    assertSame(failure, assertThrows(HttpProtocolException.class, () -> body.read(0, TimeUnit.MILLISECONDS)));
                } else {
                    assertNull(body.read(0, TimeUnit.MILLISECONDS));
                }
            } finally {
                body.close();
                if (owned != null) {
                    owned.release();
                }
                first.release();
                last.release();
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentOfferAndCloseNeverLeaveAnUnownedChunk() throws Exception {
        for (int round = 0; round < 128; round++) {
            InternalBodyChannel body = body(1, BackpressureStrategy.FAST_FAIL);
            ByteBuf buffer = ByteBuf.wrap(new byte[] { 9 });
            buffer.retain();
            try {
                CyclicBarrier start = new CyclicBarrier(2);

                Future<Boolean> offered = this.workers.submit(() -> {
                    start.await(3, TimeUnit.SECONDS);
                    return body.offer(new DefaultLastHttpContent(buffer));
                });
                Future<?> closed = this.workers.submit(() -> {
                    start.await(3, TimeUnit.SECONDS);
                    body.close();
                    return null;
                });
                assertTrue(offered.get(3, TimeUnit.SECONDS));
                closed.get(3, TimeUnit.SECONDS);

                assertEquals(1, buffer.refCnt(), "neither the queue nor the rejected offer released ownership");
                assertNull(body.read(0, TimeUnit.MILLISECONDS));
            } finally {
                body.close();
                buffer.release();
            }
        }
    }

    @Test
    public void throwingStrategyDoesNotTakeOwnershipOfTheBorrowedChunk() {
        IllegalStateException failure = new IllegalStateException("strategy failed");
        InternalBodyChannel body = body(1, (channel, content) -> {
            throw failure;
        });
        ByteBuf first = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf second = ByteBuf.wrap(new byte[] { 2 });

        assertTrue(body.offer(new DefaultHttpContent(first)));

        HttpContent pending = new DefaultHttpContent(second);
        assertSame(failure, assertThrows(IllegalStateException.class, () -> body.admit(pending, () -> () -> {
        })));
        assertEquals(1, first.refCnt());
        assertEquals(1, second.refCnt());
        pending.release();
        assertEquals(0, second.refCnt());
        body.close();
        assertEquals(0, first.refCnt());
    }

    @Test
    public void rejectionKeepsOnlyPreviouslyAcceptedChunksUntilTheOwnerCloses() {
        InternalBodyChannel body = body(1, BackpressureStrategy.FAST_FAIL);
        ByteBuf first = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf second = ByteBuf.wrap(new byte[] { 2 });

        assertTrue(body.offer(new DefaultHttpContent(first)));
        assertFalse(body.offer(new DefaultLastHttpContent(second)));
        assertEquals(1, first.refCnt());
        assertEquals(0, second.refCnt());
        assertFalse(body.isComplete());
        body.close();
        assertEquals(0, first.refCnt());
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void boundedQueuePreservesAllLargeBodyChunksAndTheirOrder() throws Exception {
        InternalBodyChannel body = body(2, BackpressureStrategy.FAST_FAIL);
        Semaphore slots = new Semaphore(2);
        Future<Integer> consumed = this.workers.submit(() -> {
            int count = 0;
            while (!body.isComplete()) {
                HttpContent content = body.read(3, TimeUnit.SECONDS);
                assertNotNull(content);
                slots.release();
                try {
                    if (content.content().readableBytes() > 0) {
                        assertEquals(4096, content.content().readableBytes());
                        assertEquals(count++, content.content().readByte() & 0xff);
                    }
                } finally {
                    content.release();
                }
            }

            return count;
        });

        for (int i = 0; i < 256; i++) {
            assertTrue(slots.tryAcquire(3, TimeUnit.SECONDS));
            byte[] bytes = new byte[4096];
            bytes[0] = (byte) i;
            ByteBuf data = ByteBuf.wrap(bytes);
            assertTrue(body.offer(new DefaultHttpContent(data)), "consumer did not keep up at chunk " + i);
        }

        assertTrue(slots.tryAcquire(3, TimeUnit.SECONDS));
        assertTrue(body.offer(new DefaultLastHttpContent(ByteBuf.EMPTY)));
        assertEquals(Integer.valueOf(256), consumed.get(3, TimeUnit.SECONDS));
        assertTrue(body.isComplete());
    }

    private InternalBodyChannel body(int capacity, BackpressureStrategy strategy) {
        InternalBodyChannel body = new InternalBodyChannel(capacity, strategy, this.channel);
        this.bodies.add(body);
        return body;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aShorterDecisionMustNotWaitForThePreviousLongDeadline() throws Exception {
        AtomicInteger decisions = new AtomicInteger();
        InternalBodyChannel body = body(1, (channel, content) -> BackpressureStrategy.Decision.waitFor(decisions.getAndIncrement() == 0 ? 5000 : 50));
        HttpContent pending = new DefaultHttpContent(ByteBuf.wrap(new byte[] { 2 }));
        HttpContent later = new DefaultHttpContent(ByteBuf.wrap(new byte[] { 3 }));
        CountDownLatch expired = new CountDownLatch(1);

        try {
            assertTrue(body.offer(new DefaultHttpContent(ByteBuf.wrap(new byte[] { 1 }))));
            assertEquals(InternalBodyChannel.Admission.WAITING, body.admit(pending, () -> () -> {
            }));
            body.read(0, TimeUnit.MILLISECONDS).release();

            assertEquals(InternalBodyChannel.Admission.READY, body.admit(pending, () -> () -> {
            }));
            assertTrue(body.offer(pending));
            assertEquals(InternalBodyChannel.Admission.WAITING, body.admit(later, () -> expired::countDown));
            assertTrue(expired.await(1, TimeUnit.SECONDS), "short decision reused the old five-second timer");
            assertEquals(InternalBodyChannel.Admission.REJECTED, body.admit(later, () -> expired::countDown));
            assertEquals(1, later.content().refCnt());
        } finally {
            later.release();
            body.close();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void boundedWaitBorrowsUpstreamDataAndConsumptionWakesItsProducer() throws Exception {
        InternalBodyChannel body = body(1, BackpressureStrategy.limitedWait(5000));
        ByteBuf first = ByteBuf.wrap(new byte[] { 1 });
        HttpContent pending = new DefaultLastHttpContent(ByteBuf.wrap(new byte[] { 2 }));
        CountDownLatch resumed = new CountDownLatch(1);

        assertTrue(body.offer(new DefaultHttpContent(first)));
        assertEquals(InternalBodyChannel.Admission.WAITING, body.admit(pending, () -> resumed::countDown));
        assertEquals(1, pending.content().refCnt());
        assertEquals(1, resumed.getCount());
        HttpContent consumed = body.read(0, TimeUnit.MILLISECONDS);
        consumed.release();

        assertTrue(resumed.await(1, TimeUnit.SECONDS));
        assertEquals(InternalBodyChannel.Admission.READY, body.admit(pending, () -> resumed::countDown));
        assertTrue(body.offer(pending));
        assertFalse(body.isComplete());
        assertSame(pending, body.read(0, TimeUnit.MILLISECONDS));
        pending.release();

        assertTrue(body.isComplete());
        assertEquals(0, first.refCnt());
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void deadlineWakesTheProducerWithoutTakingItsChunk() throws Exception {
        InternalBodyChannel body = body(1, BackpressureStrategy.limitedWait(100));
        ByteBuf first = ByteBuf.wrap(new byte[] { 1 });
        HttpContent pending = new DefaultHttpContent(ByteBuf.wrap(new byte[] { 2 }));
        CountDownLatch resumed = new CountDownLatch(1);

        assertTrue(body.offer(new DefaultHttpContent(first)));
        try {
            assertEquals(InternalBodyChannel.Admission.WAITING, body.admit(pending, () -> resumed::countDown));
            assertTrue(resumed.await(3, TimeUnit.SECONDS));
            assertEquals(InternalBodyChannel.Admission.REJECTED, body.admit(pending, () -> resumed::countDown));
            assertEquals(1, pending.content().refCnt());
            body.close();

            assertEquals(0, first.refCnt());
            assertEquals(1, pending.content().refCnt());
        } finally {
            pending.release();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeWakesAWaitingProducerWithoutReleasingBorrowedData() throws Exception {
        InternalBodyChannel body = body(1, BackpressureStrategy.limitedWait(5000));
        assertTrue(body.offer(new DefaultHttpContent(ByteBuf.wrap(new byte[] { 1 }))));
        HttpContent pending = new DefaultHttpContent(ByteBuf.wrap(new byte[] { 2 }));
        CountDownLatch resumed = new CountDownLatch(1);

        try {
            assertEquals(InternalBodyChannel.Admission.WAITING, body.admit(pending, () -> resumed::countDown));
            body.close();

            assertTrue(resumed.await(1, TimeUnit.SECONDS));
            assertEquals(1, pending.content().refCnt());
            assertEquals(InternalBodyChannel.Admission.READY, body.admit(pending, () -> resumed::countDown));
        } finally {
            pending.release();
        }
    }

    @Test
    public void boundedWaitDecisionsValidateTheirDeadlines() {
        assertSame(BackpressureStrategy.Decision.reject(), BackpressureStrategy.Decision.waitFor(0));
        assertThrows(IllegalArgumentException.class, () -> BackpressureStrategy.limitedWait(-1));
        assertThrows(IllegalArgumentException.class, () -> BackpressureStrategy.limitedWait(Long.MAX_VALUE));
    }

    @Test
    public void failedCapacityNotificationCannotLeakADequeuedChunk() {
        InternalBodyChannel body = body(1, BackpressureStrategy.limitedWait(1000));
        ByteBuf first = ByteBuf.wrap(new byte[] { 1 });
        HttpContent pending = new DefaultHttpContent(ByteBuf.wrap(new byte[] { 2 }));
        IllegalStateException failure = new IllegalStateException("resume failed");

        assertTrue(body.offer(new DefaultHttpContent(first)));
        try {
            assertEquals(InternalBodyChannel.Admission.WAITING, body.admit(pending, () -> () -> {
                throw failure;
            }));
            assertSame(failure, assertThrows(IllegalStateException.class, () -> body.read(0, TimeUnit.MILLISECONDS)));
            assertEquals(0, first.refCnt());
            assertEquals(1, pending.content().refCnt());
        } finally {
            pending.release();
        }
    }

    @Test
    public void closeCleanupContinuesAfterReleaseFailuresAndStillWakesProducer() throws Exception {
        verifyFailedCleanup(false);
    }

    @Test
    public void rejectionCleanupPreservesBodyFailureAndReleasesEveryChunk() throws Exception {
        verifyFailedCleanup(true);
    }

    private void verifyFailedCleanup(boolean reject) throws Exception {
        InternalBodyChannel body = body(3, BackpressureStrategy.limitedWait(5000));
        IllegalStateException firstFailure = new IllegalStateException("first release failed");
        AssertionError secondFailure = new AssertionError("later release failed");
        IllegalArgumentException wakeFailure = new IllegalArgumentException("resume failed");
        AtomicInteger released = new AtomicInteger();
        AtomicInteger resumed = new AtomicInteger();
        ByteBuf[] buffers = { ByteBuf.wrap(new byte[] { 1 }), ByteBuf.wrap(new byte[] { 2 }), ByteBuf.wrap(new byte[] { 3 }) };
        HttpContent pending = new DefaultHttpContent(ByteBuf.wrap(new byte[] { 4 }));
        HttpProtocolException rejection = new HttpProtocolException(HttpStatus.SERVICE_UNAVAILABLE, "body rejected");

        try {
            assertTrue(body.offer(failingContent(buffers[0], firstFailure, released)));
            assertTrue(body.offer(failingContent(buffers[1], firstFailure, released)));
            assertTrue(body.offer(failingContent(buffers[2], secondFailure, released)));
            assertEquals(InternalBodyChannel.Admission.WAITING, body.admit(pending, () -> () -> {
                resumed.incrementAndGet();
                throw wakeFailure;
            }));
            Throwable thrown = assertThrows(IllegalStateException.class, () -> {
                if (reject) {
                    body.fail(rejection);
                } else {
                    body.close();
                }
            });
            assertSame(firstFailure, thrown);
            assertEquals(3, released.get(), "one failed release skipped the rest of the detached queue");
            for (ByteBuf buffer : buffers)
                assertEquals(0, buffer.refCnt());

            assertEquals(1, resumed.get(), "producer recovery must run despite a release failure");
            assertArrayEquals(new Throwable[] { secondFailure, wakeFailure }, thrown.getSuppressed());
            assertEquals(1, pending.content().refCnt(), "admission only borrows upstream data");
            if (reject) {
                assertSame(rejection, assertThrows(HttpProtocolException.class, () -> body.read(0, TimeUnit.MILLISECONDS)));
            } else {
                assertNull(body.read(0, TimeUnit.MILLISECONDS));
            }
            body.close();

            assertEquals(3, released.get());
            assertEquals(1, resumed.get());
        } finally {
            pending.release();
            // The negative implementation abandons the detached queue; release its remaining payloads.
            for (ByteBuf buffer : buffers)
                if (buffer.refCnt() > 0) {
                    buffer.release();
                }
        }
    }

    @Test
    public void readCleanupPreservesTheNotificationFailure() {
        verifyFailedReadCleanup(false);
    }

    @Test
    public void readCleanupDoesNotSuppressAnExceptionOntoItself() {
        verifyFailedReadCleanup(true);
    }

    private void verifyFailedReadCleanup(boolean sameFailure) {
        InternalBodyChannel body = body(1, BackpressureStrategy.limitedWait(5000));
        IllegalStateException wakeFailure = new IllegalStateException("resume failed");
        Throwable cleanupFailure = sameFailure ? wakeFailure : new AssertionError("release failed");
        AtomicInteger released = new AtomicInteger();
        ByteBuf buffer = ByteBuf.wrap(new byte[] { 1 });
        HttpContent pending = new DefaultHttpContent(ByteBuf.wrap(new byte[] { 2 }));

        try {
            assertTrue(body.offer(failingContent(buffer, cleanupFailure, released)));
            assertEquals(InternalBodyChannel.Admission.WAITING, body.admit(pending, () -> () -> {
                throw wakeFailure;
            }));
            assertSame(wakeFailure, assertThrows(IllegalStateException.class, () -> body.read(0, TimeUnit.MILLISECONDS)));
            assertEquals(1, released.get());
            assertEquals(0, buffer.refCnt());
            assertArrayEquals(sameFailure ? new Throwable[0] : new Throwable[] { cleanupFailure }, wakeFailure.getSuppressed());
        } finally {
            pending.release();
        }
    }

    private static HttpContent failingContent(ByteBuf buffer, Throwable failure, AtomicInteger released) {
        return new DefaultHttpContent(buffer) {
            @Override
            public void release() {
                super.release();
                released.incrementAndGet();
                if (failure instanceof Error) {
                    throw (Error) failure;
                }

                throw (RuntimeException) failure;
            }
        };
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(3, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static void awaitWaiting(AtomicReference<Thread> reader) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline) {
            Thread thread = reader.get();
            if (thread != null && thread.getState() == Thread.State.TIMED_WAITING) {
                return;
            }

            Thread.sleep(1);
        }
        fail("reader did not enter its timed wait");
    }
}
