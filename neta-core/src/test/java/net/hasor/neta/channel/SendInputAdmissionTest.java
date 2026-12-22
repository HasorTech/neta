/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoRcvQueueView;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class SendInputAdmissionTest {
    @Test
    void channelSlotsApplyPerDirectionUnlessOverridden() throws Exception {
        try (NetManager manager = new NetManager()) {
            VrtSoConfig transport = VrtSoConfig.asServer();
            transport.setRcvSlotSize(2);
            transport.setSndSlotSize(3);
            ProtoConfig first = new ProtoConfig();
            first.setSndSlotSize(5);
            ProtoConfig last = new ProtoConfig();
            last.setRcvSlotSize(1);
            ProtoConfig unlimited = new ProtoConfig();
            unlimited.setSndSlotSize(-1);
            ProtoHandler<Object, Object> encoder = (ctx, source, target) -> ProtoStatus.Next;
            NetChannel channel = manager.connectSync(new VrtSocketAddress(1), ctx -> {
                ctx.addLastEncoder("first", first, encoder);
                ctx.addLastEncoder("unlimited", unlimited, encoder);
                ctx.addLastEncoder("last", last, encoder);
            }, transport);
            assertEquals(2, channel.protoStack.rcvUpSlotSize());
            assertEquals(3, channel.protoStack.sendInput(null).slotSize());
            assertEquals(5, channel.protoStack.sendInput("first").slotSize());
            assertEquals(Integer.MAX_VALUE, channel.protoStack.sendInput("unlimited").slotSize());
        }
    }

    @Test
    void retainedSendViewBlocksAdmissionUntilReleased() throws Exception {
        try (NetManager manager = new NetManager()) {
            VrtSoConfig slots = VrtSoConfig.asServer();
            slots.setSndSlotSize(1);
            CompletableFuture<ProtoRcvQueueView<Object>> held = new CompletableFuture<>();
            ProtoHandler<Object, Object> encoder = (ctx, source, target) -> {
                if (source.hasMore()) {
                    source.drainToQueue("held", 1);
                    held.complete(source.queueView("held"));
                }
                return ProtoStatus.Next;
            };
            NetChannel channel = manager.connectSync(new VrtSocketAddress(1), ctx -> ctx.addLastEncoder("hold", encoder), slots);
            channel.sendData("a").get(3, TimeUnit.SECONDS);
            var view = held.get(3, TimeUnit.SECONDS);
            assertFalse(channel.isWritable());
            var ready = channel.whenWritable();
            assertInstanceOf(ProtoFullException.class, channel.sendData("b").getCause());
            channel.flush().get(3, TimeUnit.SECONDS);
            assertFalse(ready.isDone());
            assertEquals("a", view.takeMessage());
            assertSame(channel, ready.get(3, TimeUnit.SECONDS));
            assertTrue(channel.isWritable());
        }
    }

    @Test
    void batchUsesMessageSlotsAndFlushNeedsNoSlot() throws Exception {
        try (Fixture f = new Fixture(3)) {
            NetChannel channel = f.channel;
            var first = channel.sendData("a");
            assertEquals(2, channel.protoStack.sendInput(null).slotSize());
            assertInstanceOf(ProtoFullException.class, channel.sendData(new Object[] { "b", "c", "d" }).getCause());
            assertTrue(channel.isWritable());
            var batch = channel.sendData(new Object[] { "b", "c" });
            assertFalse(channel.isWritable());
            var flush = channel.flush();
            assertFalse(flush.isDone());
            var ready = channel.whenWritable();
            assertFalse(ready.isDone());
            ByteBuf rejected = ByteBuf.wrap(new byte[8192]);
            try {
                assertInstanceOf(ProtoFullException.class, channel.sendData(rejected).getCause());
                assertEquals(1, rejected.refCnt());
            } finally {
                rejected.release();
            }
            f.resume.complete(null);
            assertSame(channel, ready.get(3, TimeUnit.SECONDS));
            first.get(3, TimeUnit.SECONDS);
            batch.get(3, TimeUnit.SECONDS);
            flush.get(3, TimeUnit.SECONDS);
            assertEquals(3, channel.protoStack.sendInput(null).slotSize());
        }
    }

    @Test
    void defaultSlotsAreUnbounded() throws Exception {
        try (Fixture f = new Fixture(-1)) {
            List<Future<?>> accepted = new ArrayList<>();
            for (int i = 0; i < 1025; i++) {
                accepted.add(f.channel.sendData(i));
            }
            assertTrue(f.channel.isWritable());
            f.resume.complete(null);
            for (Future<?> send : accepted) {
                send.get(3, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void namedEntryUsesItsOwnSlots() throws Exception {
        try (Fixture f = new Fixture(1)) {
            NetChannel channel = f.channel;
            var first = channel.sendData("a", "inner");
            assertInstanceOf(ProtoFullException.class, channel.sendData("b", "inner").getCause());
            assertTrue(channel.isWritable());
            var last = channel.sendData("c");
            assertFalse(channel.isWritable());
            f.resume.complete(null);
            first.get(3, TimeUnit.SECONDS);
            last.get(3, TimeUnit.SECONDS);
            assertTrue(channel.isWritable());
        }
    }

    @Test
    void concurrentProducersCannotOverbookAndCloseFailsWaiters() throws Exception {
        try (Fixture f = new Fixture(7)) {
            ExecutorService producers = Executors.newFixedThreadPool(8);
            try {
                List<java.util.concurrent.Future<Future<?>>> submissions = new ArrayList<>();
                for (int i = 0; i < 128; i++) {
                    submissions.add(producers.submit(() -> f.channel.sendData("message")));
                }
                List<Future<?>> accepted = new ArrayList<>();
                for (var submitted : submissions) {
                    Future<?> result = submitted.get(3, TimeUnit.SECONDS);
                    if (result.isDone()) {
                        assertInstanceOf(ProtoFullException.class, result.getCause());
                    } else {
                        accepted.add(result);
                    }
                }
                assertEquals(7, accepted.size());
                assertFalse(f.channel.isWritable());
                var ready = f.channel.whenWritable();
                f.channel.closeNow();
                assertInstanceOf(SoCloseException.class, ready.getCause());
                assertEquals(7, f.channel.protoStack.sendInput(null).slotSize());
                for (Future<?> result : accepted) {
                    assertInstanceOf(SoCloseException.class, result.getCause());
                }
            } finally {
                producers.shutdownNow();
            }
        }
    }

    private static final class Fixture implements AutoCloseable {
        final NetManager              manager;
        final NetChannel              channel;
        final CompletableFuture<Void> resume = new CompletableFuture<>();

        Fixture(int limit) throws Exception {
            NetConfig config = new NetConfig();
            config.setTaskThreads(1);
            ProtoConfig slots = new ProtoConfig();
            slots.setSndSlotSize(limit);
            ProtoHandler<Object, Object> forward = (ctx, source, target) -> {
                while (source.hasMore() && target.hasSlot()) {
                    target.offerMessage(source.takeMessage());
                }
                return ProtoStatus.Next;
            };
            this.manager = new NetManager(config);
            this.channel = this.manager.connectSync(new VrtSocketAddress(1), ctx -> {
                ctx.addLastEncoder("inner", slots, forward);
                ctx.addLastEncoder("outer", slots, forward);
            }, VrtSoConfig.asServer());
            CompletableFuture<Void> started = new CompletableFuture<>();
            assertTrue(this.channel.soContext.dispatchSend(this.channel, () -> {
                started.complete(null);
                this.resume.orTimeout(10, TimeUnit.SECONDS).join();
            }));
            started.get(3, TimeUnit.SECONDS);
        }

        @Override
        public void close() throws IOException {
            this.resume.complete(null);
            this.manager.shutdown();
        }
    }
}
