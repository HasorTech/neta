/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.client.http;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.DefaultHttpContent;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.nhttp.client.internal.RequestBatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class RequestBatchOwnershipTest {
    @Test
    public void rejectionBeforeEntryReleasesExactlyOnceAndCannotPublish() throws Throwable {
        try (BatchFixture fixture = new BatchFixture(1)) {
            fixture.batch.releaseIfUnclaimed();
            fixture.batch.releaseIfUnclaimed();
            fixture.assertReleased(1, 1, 1);
            fixture.step();

            assertFalse(fixture.src.hasMore());
            assertFalse(fixture.dst.hasMore());
            fixture.assertReleased(1, 1, 1);
        }
    }

    @Test
    public void zeroOutputCapacityStillTransfersCleanupToPipeline() throws Throwable {
        try (BatchFixture fixture = new BatchFixture(0)) {
            fixture.step();
            fixture.batch.releaseIfUnclaimed();

            fixture.assertReleased(0, 0, 0);
            assertSame(fixture.batch, fixture.src.peekMessage());
            fixture.src.clearAndRelease();
            fixture.assertReleased(1, 1, 1);
        }
    }

    @Test
    public void partialDeliverySeparatesRemainingAndTransferredOwnership() throws Throwable {
        try (BatchFixture fixture = new BatchFixture(1)) {
            fixture.step();
            assertSame(fixture.originals[0], fixture.dst.peekMessage());
            assertNull(fixture.objects[0]);
            fixture.batch.releaseIfUnclaimed();
            fixture.assertReleased(0, 0, 0);
            fixture.src.clearAndRelease();
            fixture.assertReleased(0, 1, 1);
            fixture.dst.clearAndRelease();
            fixture.assertReleased(1, 1, 1);
        }
    }

    @Test
    public void oneSlotResumePreservesObjectIdentityAndOrder() throws Throwable {
        try (BatchFixture fixture = new BatchFixture(1)) {
            for (int i = 0; i < fixture.originals.length; i++) {
                fixture.step();
                assertSame(fixture.originals[i], fixture.dst.peekMessage());
                assertNull(fixture.objects[i]);
                assertEquals(i < fixture.originals.length - 1, fixture.src.hasMore());
                fixture.dst.skipMessage(1);
            }
            fixture.batch.releaseIfUnclaimed();
            fixture.batch.release();
            fixture.assertReleased(1, 1, 1);
        }
    }

    @Test
    public void rawHttpObjectsRetainExistingPassThroughBehavior() throws Throwable {
        try (BatchFixture fixture = new BatchFixture(1)) {
            fixture.src.takeMessage();
            assertTrue(fixture.src.offerMessage(fixture.originals[0]));
            fixture.objects[0] = null;
            fixture.step();

            assertFalse(fixture.src.hasMore());
            assertSame(fixture.originals[0], fixture.dst.takeMessage());
            fixture.originals[0].release();
            fixture.batch.releaseIfUnclaimed();
            fixture.assertReleased(1, 1, 1);
        }
    }

    @Test
    public void emptyBatchDoesNotRequireAnOutputSlot() throws Throwable {
        RequestBatch batch = new RequestBatch(new HttpObject[0]);
        ProtoQueue<Object> src = new ProtoQueue<>(1);
        ProtoQueue<HttpObject> dst = new ProtoQueue<>(0);

        try {
            assertTrue(src.offerMessage(batch));
            assertEquals(ProtoStatus.Next, RequestBatch.ENCODER.onMessage(null, src, dst));
            assertFalse(src.hasMore());
            batch.releaseIfUnclaimed();
        } finally {
            src.clearAndRelease();
            batch.release();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void actualClosedChannelRejectsWithoutRetainingBody() throws Throwable {
        NetManager manager = new NetManager();
        try (BatchFixture fixture = new BatchFixture(1)) {
            NetChannel channel = manager.connectSync(new VrtSocketAddress(1), ctx -> ctx.addLastEncoder("http-call", RequestBatch.ENCODER), VrtSoConfig.asServer());
            channel.closeNow();
            Future<?> result = fixture.batch.send(channel);
            assertTrue(result.isDone());
            assertNotNull(result.getCause());
            fixture.assertReleased(1, 1, 1);
        } finally {
            manager.shutdown();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void actualOneSlotPipelineOwnsPartiallyDeliveredBatchUntilClose() throws Throwable {
        NetManager manager = new NetManager();
        try (BatchFixture fixture = new BatchFixture(1)) {
            ProtoConfig limits = new ProtoConfig();
            limits.setSndSlotSize(1);
            NetChannel channel = manager.connectSync(new VrtSocketAddress(1), ctx -> {
                ctx.addLastEncoder("blocked", limits, (context, src, dst) -> ProtoStatus.Next);
                ctx.addLastEncoder("http-call", limits, RequestBatch.ENCODER);
            }, VrtSoConfig.asServer());
            fixture.src.takeMessage();
            Future<?> result = fixture.batch.send(channel);
            assertNull(result.getCause());
            assertNull(fixture.objects[0], "at least one object reached the pipeline");
            assertNotNull(fixture.objects[2], "one-slot downstream retains the remaining batch");
            fixture.batch.releaseIfUnclaimed();
            fixture.assertReleased(0, 0, 0);
            channel.closeNow();
            fixture.assertReleased(1, 1, 1);
        } finally {
            manager.shutdown();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectionAndClaimRaceNeverDuplicateOwnership() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (int attempt = 0; attempt < 200; attempt++) {
                try (BatchFixture fixture = new BatchFixture(1)) {
                    CountDownLatch start = new CountDownLatch(1);
                    java.util.concurrent.Future<?> delivery = executor.submit(() -> {
                        start.await();
                        try {
                            fixture.step();
                        } catch (Throwable failure) {
                            throw new AssertionError(failure);
                        }
                        return null;
                    });
                    java.util.concurrent.Future<?> rejection = executor.submit(() -> {
                        start.await();
                        fixture.batch.releaseIfUnclaimed();
                        return null;
                    });
                    start.countDown();
                    delivery.get(3, TimeUnit.SECONDS);
                    rejection.get(3, TimeUnit.SECONDS);
                    fixture.src.clearAndRelease();
                    fixture.dst.clearAndRelease();
                    fixture.batch.release();
                    fixture.assertReleased(1, 1, 1);
                }
            }
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    private static final class BatchFixture implements AutoCloseable {
        private final CountingContent[]      originals = new CountingContent[3];
        private final ByteBuf[]              observers = new ByteBuf[3];
        private final HttpObject[]           objects   = new HttpObject[3];
        private final ProtoQueue<Object>     src       = new ProtoQueue<>(1);
        private final ProtoQueue<HttpObject> dst;
        private final RequestBatch           batch;

        private BatchFixture(int outputSlots) {
            for (int i = 0; i < originals.length; i++) {
                observers[i] = ByteBuf.wrap(new byte[] { (byte) i });
                originals[i] = new CountingContent(observers[i].retain());
                objects[i] = originals[i];
            }
            this.dst = new ProtoQueue<>(outputSlots);
            this.batch = new RequestBatch(objects);
            assertTrue(src.offerMessage(batch));
        }

        private void step() throws Throwable {
            assertEquals(ProtoStatus.Next, RequestBatch.ENCODER.onMessage(null, src, dst));
        }

        private void assertReleased(int... counts) {
            for (int i = 0; i < counts.length; i++) {
                assertEquals(counts[i], originals[i].releases, "object release count at " + i);
                assertEquals(2 - counts[i], observers[i].refCnt(), "payload references at " + i);
            }
        }

        @Override
        public void close() {
            src.clearAndRelease();
            dst.clearAndRelease();
            batch.release();
            for (int i = 0; i < originals.length; i++) {
                if (originals[i].releases == 0) {
                    originals[i].release();
                }
                while (observers[i].refCnt() > 0) {
                    observers[i].release();
                }
            }
        }
    }

    private static final class CountingContent extends DefaultHttpContent {
        private int releases;

        private CountingContent(ByteBuf content) {
            super(content);
        }

        @Override
        public void release() {
            releases++;
            super.release();
        }
    }
}
