/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class NetChannelReceiveAdmissionTest {
    @Test
    public void rejectedSingleInputIsReleased() throws Throwable {
        verifyReceive(0);
    }

    @Test
    public void rejectedBatchIsReleasedAtomically() throws Throwable {
        verifyReceive(1);
    }

    @Test
    public void rejectedDirectInputIsReleased() throws Throwable {
        verifyReceive(2);
    }

    @Test
    public void rejectedVirtualInputIsReleasedBeforeClose() throws Throwable {
        verifyReceive(3);
    }

    private void verifyReceive(int mode) throws Throwable {
        NetManager manager = new NetManager();
        ByteBuf queued = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf rejected = ByteBuf.wrap(new byte[] { 2 });
        ByteBuf second = ByteBuf.wrap(new byte[] { 3 });
        queued.retain();
        rejected.retain();
        AtomicInteger calls = new AtomicInteger();
        try {
            VrtChannel channel = stalledChannel(manager, calls, false);
            channel.receiveData(queued);
            assertEquals(2, queued.refCnt());
            if (mode == 3) {
                channel.receiveData(rejected);
                assertTrue(channel.isClose());
            } else {
                try {
                    if (mode == 0) {
                        channel.notifyRcvSingle(rejected);
                    } else if (mode == 1) {
                        second.retain();
                        channel.notifyRcv(new Object[] { rejected, second });
                    } else {
                        channel.receiveDataAndReturning(rejected);
                    }
                    fail("full receive queue accepted another input");
                } catch (ProtoFullException expected) {
                    assertEquals(1, calls.get(), "rejected input did not enter the decoder");
                }

                assertEquals(2, queued.refCnt(), "accepted input stays queue-owned until close");
            }

            assertEquals(1, rejected.refCnt(), "only the retained application reference survives rejection");
            assertEquals(1, second.refCnt());

            channel.closeNow();

            assertEquals(1, queued.refCnt());
            assertArrayEquals(new byte[] { 2 }, rejected.asByteArray());
        } finally {
            try {
                manager.shutdown();
            } finally {
                releaseRemaining(queued);
                releaseRemaining(rejected);
                releaseRemaining(second);
            }
        }
    }

    @Test
    public void rejectedObjectsContinueCleanupAfterReleaseFailure() throws Throwable {
        NetManager manager = new NetManager();
        AtomicInteger released = new AtomicInteger(), closed = new AtomicInteger();

        try {
            VrtChannel channel = stalledChannel(manager, new AtomicInteger(), false);
            channel.receiveData("held");
            try {
                channel.notifyRcv(new Object[] { (net.hasor.cobble.function.Release) () -> {
                    released.incrementAndGet();
                    throw new IllegalStateException("cleanup failure");
                }, null, (java.io.Closeable) closed::incrementAndGet });
                fail("full receive queue accepted another batch");
            } catch (ProtoFullException expected) {
                assertEquals(1, released.get());
                assertEquals(1, closed.get());
            }
        } finally {
            manager.shutdown();
        }
    }

    @Test
    public void rejectedSendStillBelongsToCaller() throws Throwable {
        NetManager manager = new NetManager();
        ByteBuf queued = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf rejected = ByteBuf.wrap(new byte[] { 2 });
        queued.retain();
        try {
            VrtChannel channel = stalledChannel(manager, new AtomicInteger(), true);
            channel.sendDataAndReturning(queued);
            try {
                channel.sendDataAndReturning(rejected);
                fail("full send queue accepted another input");
            } catch (ProtoFullException expected) {
                assertEquals(1, rejected.refCnt(), "send admission failure must not consume caller ownership");
            }

            channel.closeNow();

            assertEquals(1, queued.refCnt());
            assertArrayEquals(new byte[] { 2 }, rejected.asByteArray());
        } finally {
            try {
                manager.shutdown();
            } finally {
                releaseRemaining(queued);
                releaseRemaining(rejected);
            }
        }
    }

    @Test
    public void decoderFailureAfterConsumptionDoesNotReleaseInputAgain() throws Throwable {
        NetManager manager = new NetManager();
        ByteBuf input = ByteBuf.wrap(new byte[] { 1 });
        input.retain();
        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> ctx.addLastDecoder("consume-then-fail", (context, src, dst) -> {
                if (src.hasMore()) {
                    ((ByteBuf) src.takeMessage()).release();
                    throw new ProtoFullException("decoder failure after consumption");
                }
                return ProtoStatus.Next;
            }), VrtSoConfig.asDefault());

            channel.receiveData(input);
            channel.closeNow();

            assertEquals(1, input.refCnt());
            assertArrayEquals(new byte[] { 1 }, input.asByteArray());
        } finally {
            try {
                manager.shutdown();
            } finally {
                releaseRemaining(input);
            }
        }
    }

    private VrtChannel stalledChannel(NetManager manager, AtomicInteger calls, boolean outbound) throws Throwable {
        ProtoConfig limits = new ProtoConfig();
        limits.setRcvSlotSize(1);
        limits.setSndSlotSize(1);
        ProtoHandler<Object, Object> stalled = (context, src, dst) -> {
            if (src.hasMore()) {
                calls.incrementAndGet();
            }
            return ProtoStatus.Stop;
        };
        return (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> {
            if (outbound) {
                ctx.addLastEncoder("hold", limits, stalled);
            } else {
                ctx.addLastDecoder("hold", limits, stalled);
            }
        }, VrtSoConfig.asDefault());
    }

    private void releaseRemaining(ByteBuf buffer) {
        // Negative runs can leave both the transferred and retained reference alive.
        if (buffer.refCnt() == 2) {
            buffer.release();
        }
        if (buffer.refCnt() == 1) {
            buffer.release();
        }
    }
}
