/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.routing;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ProtoPartitionReceiveResumeTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fullFirstHandlerKeepsLaterInputUpstreamUntilResume() throws Exception {
        for (boolean defaultPartition : new boolean[] { false, true }) {
            this.assertInputBackpressure(false, defaultPartition, 1);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fullRoutedInputResumesBeforePendingParentInput() throws Exception {
        this.assertInputBackpressure(true, false, 1);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void largerParentBatchRespectsSmallerFirstHandlerCapacity() throws Exception {
        this.assertInputBackpressure(false, false, 4);
        this.assertInputBackpressure(false, true, 4);
        this.assertInputBackpressure(true, false, 4);
    }

    private void assertInputBackpressure(boolean routing, boolean defaultPartition, int parentSlots) throws Exception {
        AtomicBoolean ready = new AtomicBoolean();
        AtomicReference<ProtoContext> child = new AtomicReference<>();
        List<Integer> received = new ArrayList<>();
        List<Throwable> errors = new ArrayList<>();
        ProtoConfig one = new ProtoConfig();
        one.setRcvSlotSize(1);
        ProtoConfig parent = new ProtoConfig();
        parent.setRcvSlotSize(parentSlots);
        ProtoInitializer leaf = ctx -> ctx.addLastDecoder("gate", one, new ProtoHandler<Integer, Integer>() {
            @Override
            public void onInit(String name, int size, ProtoContext context) {
                child.set(context);
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                while (ready.get() && src.hasMore()) {
                    received.add(src.takeMessage());
                }
                return ProtoStatus.Next;
            }
        });
        ProtoInitializer init = ctx -> {
            if (routing) {
                ctx.<Integer, Integer>nextRouteAsStatic("route", parent, "leaf", routes -> routes.branchByInitializer("leaf", leaf));
            } else {
                ctx.<Integer, Integer>nextPartition("parts", parent, (context, kind, value) -> defaultPartition ? PartitionKey.defaultKey() : PartitionKey.newKey(1), parts -> parts.byDefault(leaf).byInitializer(leaf));
            }
        };
        NetManager manager = new NetManager();

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), init, VrtSoConfig.asServer());
            channel.subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> errors.add(p.getError()));
            if (parentSlots == 1) {
                channel.receiveData(1);
                channel.receiveData(2);
            } else {
                channel.receiveData(1, 2, 3);
            }

            assertTrue(errors.isEmpty(), errors.toString());
            assertTrue(received.isEmpty());

            ready.set(true);
            TestReceiveEvent.publish(child.get());
            List<Integer> expected = new ArrayList<>(parentSlots == 1 ? List.of(1, 2) : List.of(1, 2, 3));
            assertEquals(expected, received);

            channel.receiveData(4);
            expected.add(4);

            assertEquals(expected, received);
            assertTrue(errors.isEmpty(), errors.toString());
        } finally {
            manager.shutdown();
        }
    }

    @Test
    public void siblingWakeupsSurviveBlockedParentOutputAndNestedRouting() throws Exception {
        for (boolean nested : new boolean[] { false, true }) {
            List<ProtoContext> partitions = new ArrayList<>();
            List<Integer> received = new ArrayList<>();
            List<Throwable> errors = new ArrayList<>();
            AtomicBoolean ready = new AtomicBoolean();
            AtomicBoolean consumerReady = new AtomicBoolean();
            AtomicReference<ProtoContext> consumer = new AtomicReference<>();
            ProtoConfig one = new ProtoConfig();
            one.setRcvSlotSize(1);
            ProtoInitializer gate = ctx -> ctx.nextDecoder("gate", new ProtoHandler<Integer, Integer>() {
                @Override
                public void onInit(String name, int size, ProtoContext context) {
                    partitions.add(context);
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                    while (ready.get() && src.hasMore() && dst.hasSlot()) {
                        dst.offerMessage(src.takeMessage());
                    }
                    return ProtoStatus.Next;
                }
            });
            ProtoInitializer init = pipe -> pipe.<Integer, Integer>nextPartition("parts", (context, kind, value) -> PartitionKey.newKey(value.toString()), builder -> builder.byInitializer(gate));
            if (nested) {
                ProtoInitializer leaf = init;
                init = ctx -> ctx.<Integer, Integer>nextRouteAsStatic("route", "leaf", routes -> routes.branchByInitializer("leaf", leaf));
            }
            ProtoInitializer upstream = init;
            NetManager manager = new NetManager();

            try {
                VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> {
                    upstream.config(ctx);
                    ctx.addLastDecoder("consumer", one, new ProtoHandler<Integer, Integer>() {
                        @Override
                        public void onInit(String name, int size, ProtoContext context) {
                            consumer.set(context);
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                            if (consumerReady.get()) {
                                received.addAll(src.takeMessage(-1));
                            }
                            return ProtoStatus.Next;
                        }
                    });
                    ctx.addLastEncoder("ready", (context, src, dst) -> {
                        if (src.hasMore()) {
                            src.skipMessage(src.queueSize());
                            ready.set(true);
                            for (ProtoContext partition : partitions) {
                                TestReceiveEvent.publish(partition);
                            }
                        }
                        return ProtoStatus.Next;
                    });
                }, VrtSoConfig.asServer());
                channel.subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> errors.add(p.getError()));
                channel.receiveData(1, 2);
                assertEquals(2, partitions.size());

                channel.sendData(99).get();
                assertTrue(received.isEmpty());

                consumerReady.set(true);
                TestReceiveEvent.publish(consumer.get());

                assertEquals(List.of(1, 2), received);
                assertTrue(errors.isEmpty(), errors.toString());
            } finally {
                manager.shutdown();
            }
        }
    }
}
