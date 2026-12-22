/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class SoEventQueueTest {
    @Test
    void singleSourceReusesOneThreadAcrossBatchesAndBursts() throws Exception {
        NetConfig config = new NetConfig();
        config.setTaskThreads(1);
        config.setPendingEventLimit(128);
        try (NetManager manager = new NetManager(config)) {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), context -> {
            }, VrtSoConfig.asServer());
            CompletableFuture<Void> entered = new CompletableFuture<>();
            CompletableFuture<Void> ready = new CompletableFuture<>();
            List<Thread> workers = new ArrayList<>();
            List<Object> values = new ArrayList<>();
            channel.subscribeEvent(p -> {
                entered.complete(null);
                ready.orTimeout(5, TimeUnit.SECONDS).join();
                workers.add(Thread.currentThread());
                values.add(p.getEvent().getData());
            });
            try {
                channel.fireEvent(Integer.class, 0);
                entered.get(3, TimeUnit.SECONDS);
                for (int i = 1; i <= 128; i++) {
                    channel.fireEvent(Integer.class, i);
                }
                assertTrue(channel.isReadBackpressured());
            } finally {
                ready.complete(null);
            }
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertFalse(channel.isReadBackpressured());
            channel.fireEvent(Integer.class, 129);
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertEquals(130, values.size());
            for (int i = 0; i < values.size(); i++) {
                assertEquals(i, values.get(i));
                assertSame(workers.get(0), workers.get(i));
            }
            assertNotSame(Thread.currentThread(), workers.get(0));
        }
    }

    @Test
    void shutdownFromListenerDrainsQueuedChannelsInOrder() throws Exception {
        NetConfig config = new NetConfig();
        config.setTaskThreads(1);
        try (NetManager manager = new NetManager(config)) {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), context -> {
            }, VrtSoConfig.asServer());
            CompletableFuture<Void> entered = new CompletableFuture<>();
            CompletableFuture<Void> resume = new CompletableFuture<>();
            CompletableFuture<Void> done = new CompletableFuture<>();
            List<Object> order = new ArrayList<>();
            channel.subscribeEvent(event -> {
                Object value = event.getEvent().getData();
                order.add(value);
                if (value.equals(1)) {
                    entered.complete(null);
                    resume.orTimeout(3, TimeUnit.SECONDS).join();
                    try {
                        manager.close();
                    } catch (IOException failure) {
                        done.completeExceptionally(failure);
                    }
                } else if (value.equals(2)) {
                    done.complete(null);
                }
            });
            channel.fireEvent(Integer.class, 1);
            entered.get(3, TimeUnit.SECONDS);
            channel.fireEvent(Integer.class, 2);
            resume.complete(null);
            done.get(5, TimeUnit.SECONDS);
            assertEquals(List.of(1, 2), order);
        }
    }
}
