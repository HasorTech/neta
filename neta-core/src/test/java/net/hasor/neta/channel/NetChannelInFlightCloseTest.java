/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class NetChannelInFlightCloseTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void normalClosePreservesAcceptedNotificationsWithoutWaitingForListeners() throws Throwable {
        verifyClose(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forceCloseDoesNotReleaseABorrowedFragmentDuringDelivery() throws Throwable {
        verifyClose(true);
    }

    private void verifyClose(boolean force) throws Throwable {
        CloseTaskProbe probe = new CloseTaskProbe();
        ExecutorService sender = Executors.newSingleThreadExecutor();
        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch continueSend = new CountDownLatch(1);
        AtomicReference<Throwable> deliveryError = new AtomicReference<>();
        List<String> received = new ArrayList<>();
        ByteBuf head = ByteBuf.wrap("head".getBytes(StandardCharsets.US_ASCII));
        ByteBuf body = ByteBuf.wrap("body".getBytes(StandardCharsets.US_ASCII));

        try {
            NetChannel channel = probe.connect(ctx -> {
            }, VrtSoConfig.asServer());
            channel.subscribe(p -> p.isOutbound() && p.isSuccess(), p -> {
                if (p.getData() instanceof ByteBuf data) {
                    try {
                        if (data == head) {
                            firstEntered.countDown();
                            assertTrue(continueSend.await(3, TimeUnit.SECONDS));
                        }
                        received.add(data.getString(0, data.readableBytes(), StandardCharsets.US_ASCII));
                    } catch (Throwable e) {
                        deliveryError.set(e);
                    }
                }
            });
            java.util.concurrent.Future<Future<NetChannel>> sending = sender.submit(() -> channel.sendEncoded(new Object[] { head, body }));
            assertTrue(firstEntered.await(3, TimeUnit.SECONDS));
            sending.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS);
            assertTrue(channel.wContext.isEmpty());
            if (force) {
                channel.closeNow();
            } else {
                CloseTaskProbe.Attempt closing = probe.start(channel);
                for (int i = 0; i < 100 && !closing.isClosed(); i++) {
                    closing.step();
                }
                assertTrue(closing.isClosed());
            }
            assertEquals(1, head.refCnt());
            assertEquals(1, body.refCnt());
            continueSend.countDown();
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertEquals(List.of("head", "body"), received);
            assertNull(deliveryError.get());
            assertEquals(0, head.refCnt());
            assertEquals(0, body.refCnt());
        } finally {
            continueSend.countDown();
            sender.shutdown();
            try {
                assertTrue(sender.awaitTermination(5, TimeUnit.SECONDS));
            } finally {
                probe.close();
            }
        }
    }
}
