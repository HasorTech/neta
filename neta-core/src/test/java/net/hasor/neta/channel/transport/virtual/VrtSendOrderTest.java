/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.virtual;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.ObjectUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class VrtSendOrderTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void synchronousReplyCannotOvertakeTheCurrentSendBatch() throws Exception {
        NetManager neta = new NetManager();
        try {
            List<String> received = new ArrayList<>();
            CountDownLatch delivered = new CountDownLatch(3);
            VrtChannel client = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), ctx -> ctx.addLastDecoder("reply", (context, src, dst) -> {
                while (src.hasMore()) {
                    src.takeMessage();
                    context.sendData("third");
                }
                return ProtoStatus.Next;
            }), VrtSoConfig.asClient());
            VrtChannel server = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), ctx -> ctx.addLastDecoder("reply", (context, src, dst) -> {
                while (src.hasMore()) {
                    String value = (String) src.takeMessage();
                    received.add(value);
                    delivered.countDown();
                    if (StringUtils.equals("first", value)) {
                        context.sendData("reply");
                    }
                }
                return ProtoStatus.Next;
            }), VrtSoConfig.asServer());
            VrtTransfer transfer = new VrtTransfer(neta);

            try {
                AtomicBoolean lockedDelivery = new AtomicBoolean();
                transfer.linkTo(client, server, (src, dst) -> {
                    lockedDelivery.compareAndSet(false, Thread.holdsLock(client));
                    VrtTransfer.direct().doTransfer(src, dst);
                });
                transfer.linkTo(server, client, (src, dst) -> {
                    lockedDelivery.compareAndSet(false, Thread.holdsLock(server));
                    VrtTransfer.direct().doTransfer(src, dst);
                });
                client.sendData(new Object[] { "first", "second" }).get(3, TimeUnit.SECONDS);

                assertTrue(delivered.await(3, TimeUnit.SECONDS));
                assertEquals(Arrays.asList("first", "second", "third"), received);
                assertFalse(lockedDelivery.get(), "transport callbacks must not hold the sending pipeline lock");
            } finally {
                transfer.close();
            }
        } finally {
            neta.shutdown();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void simultaneousBidirectionalSendsAndRepliesDoNotNestTransportLocks() throws Exception {
        NetConfig config = new NetConfig();
        config.setTaskThreads(2);
        NetManager neta = new NetManager(config);
        ExecutorService threads = Executors.newFixedThreadPool(2);
        AtomicInteger requests = new AtomicInteger();
        AtomicInteger replies = new AtomicInteger();
        CountDownLatch bothReplied = new CountDownLatch(2);
        CountDownLatch bothWriting = new CountDownLatch(2);
        ProtoInitializer initializer = ctx -> ctx.addLastDecoder("reply", (context, src, dst) -> {
            while (src.hasMore()) {
                if (ObjectUtils.equals("request", src.takeMessage())) {
                    requests.incrementAndGet();
                    context.sendData("reply");
                } else {
                    replies.incrementAndGet();
                    bothReplied.countDown();
                }
            }
            return ProtoStatus.Next;
        });

        try {
            VrtChannel first = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asClient());
            VrtChannel second = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), initializer, VrtSoConfig.asServer());
            VrtTransfer transfer = new VrtTransfer(neta);
            VrtTransferHandler barrier = (src, dst) -> {
                bothWriting.countDown();
                try {
                    assertTrue(bothWriting.await(3, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                VrtTransfer.direct().doTransfer(src, dst);
            };

            try {
                transfer.linkTo(first, second, barrier);
                transfer.linkTo(second, first, barrier);
                java.util.concurrent.Future<?> firstSend = threads.submit(() -> first.sendData("request"));
                java.util.concurrent.Future<?> secondSend = threads.submit(() -> second.sendData("request"));
                ((net.hasor.cobble.concurrent.future.Future<?>) firstSend.get(3, TimeUnit.SECONDS)).get(3, TimeUnit.SECONDS);
                ((net.hasor.cobble.concurrent.future.Future<?>) secondSend.get(3, TimeUnit.SECONDS)).get(3, TimeUnit.SECONDS);

                assertEquals(2, requests.get());
                // Completion of the two requests does not imply that the replies have arrived.
                assertTrue(bothReplied.await(3, TimeUnit.SECONDS));
                assertEquals(2, replies.get());
            } finally {
                transfer.close();
            }
        } finally {
            threads.shutdownNow();
            assertTrue(threads.awaitTermination(3, TimeUnit.SECONDS));
            neta.shutdown();
        }
    }
}
