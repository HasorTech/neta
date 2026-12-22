/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.pipeline;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import static org.junit.jupiter.api.Assertions.*;

abstract class PipelineInputCloseTestSupport {
    static Fixture deferredFixture(CompletableFuture<CompletableFuture<Void>> completion, List<Integer> values, AtomicInteger ends) throws Throwable {
        return new Fixture(ctx -> {
            ctx.addLastDecoder("deferred", new ProtoHandler<Integer, Integer>() {
                @Override
                public boolean onEvent(ProtoContext context, SoEvent event) {
                    if (event.getData() instanceof SoInputCloseEvent input) {
                        completion.complete(input.defer());
                    }
                    return true;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                    while (src.hasMore() && dst.hasSlot())
                        dst.offerMessage(src.takeMessage());
                    return ProtoStatus.Next;
                }
            });
            ctx.addLastDecoder("sink", new ProtoHandler<Integer, Integer>() {
                @Override
                public boolean onEvent(ProtoContext context, SoEvent event) {
                    if (event.getData() instanceof SoInputCloseEvent) {
                        ends.incrementAndGet();
                    }
                    return true;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                    values.addAll(src.takeMessage(-1));
                    return ProtoStatus.Next;
                }
            });
        });
    }

    static ProtoConfig oneSlot() {
        ProtoConfig config = new ProtoConfig();
        config.setRcvSlotSize(1);
        config.setSndSlotSize(1);
        return config;
    }

    void verifyDeferredError(boolean routed) throws Throwable {
        AtomicBoolean open = new AtomicBoolean();
        AtomicReference<ProtoContext> consumerContext = new AtomicReference<>();
        List<String> order = new ArrayList<>();
        ProtoHandler<Integer, Integer> source = new ProtoHandler<>() {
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
                src.skipMessage(src.queueSize());
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) throws Throwable {
                if (!this.inputClosing) {
                    return this.processMessage(context, src, dst);
                }

                assertTrue(dst.offerMessage(7));
                throw new SoInputCloseException("partial next message");
            }
        };
        ProtoInitializer initialize = ctx -> {
            ProtoConfig capacity = new ProtoConfig();
            capacity.setRcvSlotSize(8);
            ctx.addLastDecoder("source", source);
            ctx.addLastDecoder("consumer", capacity, (ProtoHandler<Integer, Integer>) (context, src, dst) -> {
                consumerContext.set(context);
                if (open.get()) {
                    while (src.hasMore()) {
                        order.add("message:" + src.takeMessage());
                    }
                }
                return ProtoStatus.Next;
            });
        };
        if (routed) {
            ProtoInitializer branch = initialize;
            initialize = ctx -> {
                ProtoRoutingDuplex<Integer, Integer> route = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<Integer, Integer>) (context, src, dst) -> "one");
                route.addBranch("one", branch);
                ctx.addLast("route", route);
            };
        }
        try (Fixture fixture = new Fixture(initialize)) {
            fixture.channel.subscribe(p -> !p.isSuccess(), p -> {
                assertInstanceOf(SoInputCloseException.class, p.getError());
                order.add("error");
            });
            fixture.receive(1);
            fixture.channel.notifyInputClosed();

            assertTrue(order.isEmpty());
            assertFalse(fixture.channel.isClose());

            open.set(true);
            TestReceiveEvent.publish(consumerContext.get());

            fixture.channel.whenEventsDelivered().orTimeout(3, java.util.concurrent.TimeUnit.SECONDS).join();
            assertEquals(List.of("message:7", "error"), order);
            assertTrue(fixture.channel.isClose(), "deferred EOF error never completed the input");
        }
    }

    static ProtoHandler<Integer, Integer> sink(List<Integer> values, AtomicInteger ended) {
        return new ProtoHandler<Integer, Integer>() {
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
                while (src.hasMore()) {
                    values.add(src.takeMessage());
                }
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) throws Throwable {
                if (!this.inputClosing) {
                    return this.processMessage(context, src, dst);
                }

                this.processMessage(context, src, dst);
                assertEquals(Integer.valueOf(99), values.get(values.size() - 1));
                ended.incrementAndGet();
                context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
                return ProtoStatus.Next;
            }
        };
    }

    static final class Finisher implements ProtoHandler<Integer, Integer> {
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

        private final List<Integer> buffered = new ArrayList<>();
        private       int           cursor;
        int ends;

        private ProtoStatus processMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
            while (src.hasMore()) {
                this.buffered.add(src.takeMessage());
            }
            return ProtoStatus.Next;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) throws Throwable {
            if (!this.inputClosing) {
                return this.processMessage(context, src, dst);
            }

            this.processMessage(context, src, dst);
            while (this.cursor < this.buffered.size() && dst.hasSlot()) {
                assertTrue(dst.offerMessage(this.buffered.get(this.cursor++)));
            }
            if (this.cursor < this.buffered.size() || !dst.hasSlot()) {
                return ProtoStatus.Next;
            }

            assertTrue(dst.offerMessage(99));
            this.ends++;
            context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
            return ProtoStatus.Next;
        }
    }

    static final class Fixture implements AutoCloseable {
        private final NetManager manager = new NetManager();
        final         VrtChannel channel;

        Fixture(ProtoInitializer initializer) throws Throwable {
            VrtSoConfig config = new VrtSoConfig();
            config.setRcvSlotSize(1);
            this.channel = (VrtChannel) this.manager.connectSync(new VrtSocketAddress(1), initializer, config);
        }

        @Override
        public void close() throws Exception {
            this.channel.closeNow();
            this.channel.close().get(5, TimeUnit.SECONDS);
            this.manager.shutdown();
        }

        void receive(int... values) {
            for (int value : values) {
                this.channel.receiveData(value);
            }
        }
    }
}
