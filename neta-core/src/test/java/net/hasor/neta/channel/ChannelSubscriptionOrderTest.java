/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
public class ChannelSubscriptionOrderTest {
    @Test
    public void channelMessagesPrecedeGlobalsAndKeepRegistrationOrder() throws Exception {
        try (NetManager manager = new NetManager()) {
            List<String> calls = new ArrayList<>();
            manager.subscribe(p -> true, p -> calls.add("global-1"));
            VrtChannel a = channel(manager, 1);
            VrtChannel b = channel(manager, 2);
            manager.subscribe(a.getChannelId(), p -> calls.add("id"));
            manager.getContext().subscribe(PlayLoad::isInbound, p -> calls.add("global-2"));
            a.subscribe(PlayLoad::isInbound, p -> calls.add("local"));
            b.subscribe(p -> calls.add("other"));

            a.receiveData("A");
            a.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertEquals(List.of("id", "local", "global-1", "global-2"), calls);
            calls.clear();
            b.receiveData("B");
            b.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertEquals(List.of("other", "global-1", "global-2"), calls);
        }
    }

    @Test
    public void channelEventsPrecedeGlobalsAndKeepRegistrationOrder() throws Exception {
        try (NetManager manager = new NetManager()) {
            List<String> calls = new ArrayList<>();
            manager.subscribeEvent(p -> true, p -> calls.add("global-1"));
            VrtChannel channel = channel(manager, 1);
            channel.subscribeEvent(PlayLoad::isEvent, p -> calls.add("local"));
            manager.subscribeEvent(p -> true, p -> calls.add("global-2"));
            manager.getContext().subscribeEvent(channel.getChannelId(), p -> calls.add("id"));

            channel.fireEvent(String.class, "signal");
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertEquals(List.of("local", "id", "global-1", "global-2"), calls);
        }
    }

    @Test
    public void oneListenerCanUnsubscribeFromEachScopeIndependently() throws Exception {
        try (NetManager manager = new NetManager()) {
            VrtChannel channel = channel(manager, 1);
            List<Object> calls = new ArrayList<>();
            PlayLoadListener same = p -> calls.add(p.getEvent().getData());
            SubscribeHolder global = manager.subscribeEvent(p -> true, same);
            SubscribeHolder local = channel.subscribeEvent(same);

            channel.fireEvent(String.class, "both");
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            local.unSubscribe();
            channel.fireEvent(String.class, "global");
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            global.unSubscribe();
            channel.fireEvent(String.class, "none");
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertEquals(List.of("both", "both", "global"), calls);
        }
    }

    @Test
    public void channelCallbacksCanUnsubscribeAndFailWithoutSkippingOtherListeners() throws Exception {
        try (NetManager manager = new NetManager()) {
            VrtChannel channel = channel(manager, 1);
            List<String> calls = new ArrayList<>();
            manager.subscribe(p -> true, p -> calls.add("global"));
            AtomicReference<SubscribeHolder> first = new AtomicReference<>();
            first.set(channel.subscribe(p -> {
                calls.add("first");
                first.get().unSubscribe();
                throw new IllegalStateException("listener failure");
            }));
            channel.subscribe(p -> calls.add("last"));

            channel.receiveData(1, 2);
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertEquals(List.of("first", "last", "global", "last", "global"), calls);
        }
    }

    @Test
    public void initializerCanSubscribeBeforeTheChannelBecomesActive() throws Exception {
        try (NetManager manager = new NetManager()) {
            List<String> calls = new ArrayList<>();
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), context -> {
                SoChannel<?> source = context.getChannel();
                source.subscribe(p -> calls.add("message"));
                source.subscribeEvent(p -> calls.add("event"));
            }, VrtSoConfig.asServer());

            channel.receiveData(1);
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            channel.fireEvent(String.class, "signal");
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertEquals(List.of("message", "event"), calls);
        }
    }

    @Test
    public void failedConfigurationDetachesEarlySubscriptions() throws Exception {
        try (NetManager manager = new NetManager()) {
            AtomicReference<SoChannel<?>> configured = new AtomicReference<>();
            assertThrows(IOException.class, () -> manager.connectSync(new VrtSocketAddress(1), context -> {
                SoChannel<?> channel = context.getChannel();
                configured.set(channel);
                channel.subscribe(p -> fail());
                channel.subscribeEvent(p -> fail());
                throw new IllegalArgumentException("configuration failed");
            }, VrtSoConfig.asServer()));
            SoChannel<?> channel = configured.get();
            assertNotNull(channel);
            assertNull(manager.findChannel(channel.getChannelId()));
            assertNull(channel.subscribe(p -> fail()));
            assertNull(channel.subscribeEvent(p -> fail()));
        }
    }

    @Test
    public void closeDetachesSubscriptionsWithoutAffectingOtherChannelsOrGlobals() throws Exception {
        try (NetManager manager = new NetManager()) {
            VrtChannel a = channel(manager, 1);
            VrtChannel b = channel(manager, 2);
            List<String> calls = new ArrayList<>();
            manager.subscribe(p -> true, p -> calls.add("global"));
            manager.subscribe(a.getChannelId(), p -> calls.add("closed"));
            a.subscribeEvent(p -> calls.add("closed-event"));
            b.subscribe(p -> calls.add("other"));

            a.closeNow();
            assertNull(manager.findChannel(a.getChannelId()));
            assertNull(a.subscribe(p -> fail()));
            assertNull(a.subscribeEvent(p -> fail()));
            assertNull(manager.subscribe(a.getChannelId(), p -> fail()));
            assertNull(manager.subscribeEvent(a.getChannelId(), p -> fail()));
            b.receiveData(2);
            b.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertEquals(List.of("other", "global"), calls);
        }
    }

    @Test
    public void gracefulCloseStopsRegistrationBeforeCloseCallbacks() throws Exception {
        try (NetManager manager = new NetManager()) {
            VrtChannel channel = channel(manager, 1);
            CompletableFuture<Boolean> detached = new CompletableFuture<>();
            channel.onClose(source -> detached.complete(source.subscribe(p -> fail()) == null && source.subscribeEvent(p -> fail()) == null && manager.findChannel(source.getChannelId()) == null));
            channel.close().get(3, TimeUnit.SECONDS);
            assertTrue(detached.get(3, TimeUnit.SECONDS));
        }
    }

    @Test
    public void unsubscribeDiscardsAndReleasesQueuedEvents() throws Exception {
        try (NetManager manager = new NetManager()) {
            VrtChannel channel = channel(manager, 1);
            CompletableFuture<Void> entered = new CompletableFuture<>();
            CompletableFuture<Void> resume = new CompletableFuture<>();
            SubscribeHolder subscription = manager.subscribeEvent(channel.getChannelId(), p -> {
                entered.complete(null);
                resume.orTimeout(5, TimeUnit.SECONDS).join();
            });
            ByteBuf data = ByteBuf.wrap(new byte[] { 7 });
            try {
                channel.fireEvent(String.class, "first");
                entered.get(3, TimeUnit.SECONDS);
                // Multiple queued events hold independent references to the same buffer.
                channel.fireEvent(ByteBuf.class, data);
                channel.fireEvent(ByteBuf.class, data);
                assertEquals(3, data.refCnt());
                subscription.unSubscribe();
                assertEquals(1, data.refCnt());
            } finally {
                resume.complete(null);
                data.release();
            }
        }
    }

    @Test
    public void asyncDispatchQueuesLocalFirstAndDrainsAcceptedEventsOnClose() throws Exception {
        NetConfig config = new NetConfig();
        config.setTaskThreads(1);
        try (NetManager manager = new NetManager(config)) {
            VrtChannel channel = channel(manager, 1);
            List<String> order = new ArrayList<>();
            CompletableFuture<Void> entered = new CompletableFuture<>();
            CompletableFuture<Void> resume = new CompletableFuture<>();
            CompletableFuture<Void> drained = new CompletableFuture<>();
            manager.subscribeEvent(p -> {
                order.add("global");
                return false;
            }, p -> fail());
            List<Object> received = new ArrayList<>();
            channel.subscribeEvent(p -> {
                order.add("local");
                return true;
            }, p -> {
                entered.complete(null);
                resume.orTimeout(5, TimeUnit.SECONDS).join();
                received.add(p.getEvent().getData());
                if (received.size() == 2) {
                    drained.complete(null);
                }
            });

            try {
                channel.fireEvent(Integer.class, 1);
                entered.get(3, TimeUnit.SECONDS);
                channel.fireEvent(Integer.class, 2);
                channel.closeNow();
            } finally {
                resume.complete(null);
            }
            drained.get(3, TimeUnit.SECONDS);
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertEquals(List.of("local", "global", "local", "global"), order);
            assertEquals(List.of(1, 2), received);
        }
    }

    @Test
    public void messagesAndEventsShareCapacityAndResumeInOrder() throws Exception {
        NetConfig config = new NetConfig();
        config.setTaskThreads(1);
        config.setPendingEventLimit(2);
        try (NetManager manager = new NetManager(config)) {
            VrtChannel channel = channel(manager, 1);
            CompletableFuture<Void> entered = new CompletableFuture<>();
            CompletableFuture<Void> resume = new CompletableFuture<>();
            List<Object> delivered = new ArrayList<>();
            channel.subscribe(p -> {
                if (p.isInbound()) {
                    entered.complete(null);
                    resume.orTimeout(5, TimeUnit.SECONDS).join();
                }
                return p.isInbound();
            }, p -> delivered.add(p.getData()));
            channel.subscribeEvent(p -> delivered.add(p.getEvent().getData()));
            try {
                channel.receiveData("one");
                entered.get(3, TimeUnit.SECONDS);
                channel.fireEvent(String.class, "two");
                assertFalse(channel.isReadBackpressured());
                channel.receiveData("three");
                assertTrue(channel.isReadBackpressured());
                assertFalse(channel.whenEventsDelivered().isDone());
            } finally {
                resume.complete(null);
            }
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertFalse(channel.isReadBackpressured());
            assertEquals(List.of("one", "two", "three"), delivered);
        }
    }

    @Test
    public void overflowReleasesRejectedBufferAndDrainsAcceptedMessages() throws Exception {
        NetConfig config = new NetConfig();
        config.setPendingEventLimit(1);
        try (NetManager manager = new NetManager(config)) {
            VrtChannel channel = channel(manager, 1);
            CompletableFuture<Void> entered = new CompletableFuture<>();
            CompletableFuture<Void> resume = new CompletableFuture<>();
            ByteBuf accepted = ByteBuf.wrap(new byte[] { 1 });
            ByteBuf excess = ByteBuf.wrap(new byte[] { 2 });
            channel.subscribe(PlayLoad::isInbound, p -> {
                if (p.getData() instanceof ByteBuf buffer) {
                    buffer.release();
                } else {
                    entered.complete(null);
                    resume.orTimeout(5, TimeUnit.SECONDS).join();
                }
            });
            try {
                channel.receiveData("first");
                entered.get(3, TimeUnit.SECONDS);
                channel.receiveData(accepted, excess);
                assertEquals(1, accepted.refCnt());
                assertEquals(0, excess.refCnt());
            } finally {
                resume.complete(null);
            }
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertEquals(0, accepted.refCnt());
            assertTrue(channel.isClose());
        }
    }

    @Test
    public void slowListenerLeavesAnotherWorkerForIndependentChannels() throws Exception {
        NetConfig config = new NetConfig();
        config.setTaskThreads(2);
        try (NetManager manager = new NetManager(config)) {
            VrtChannel slow = channel(manager, 1);
            VrtChannel fast = channel(manager, 2);
            CompletableFuture<String> entered = new CompletableFuture<>();
            CompletableFuture<Void> resume = new CompletableFuture<>();
            CompletableFuture<Object> output = new CompletableFuture<>();
            slow.subscribe(p -> {
                entered.complete(Thread.currentThread().getName());
                resume.orTimeout(5, TimeUnit.SECONDS).join();
            });
            fast.subscribe(PlayLoad::isOutbound, p -> output.complete(p.getData()));
            try {
                slow.receiveData("block");
                assertTrue(entered.get(3, TimeUnit.SECONDS).startsWith("Neta-Worker-"));
                fast.sendData("reply").get(3, TimeUnit.SECONDS);
                assertEquals("reply", output.get(3, TimeUnit.SECONDS));
                assertFalse(slow.whenEventsDelivered().isDone());
            } finally {
                resume.complete(null);
            }
            slow.whenEventsDelivered().get(3, TimeUnit.SECONDS);
        }
    }

    private static VrtChannel channel(NetManager manager, int id) throws Exception {
        return (VrtChannel) manager.connectSync(new VrtSocketAddress(id), context -> {
        }, VrtSoConfig.asServer());
    }
}
