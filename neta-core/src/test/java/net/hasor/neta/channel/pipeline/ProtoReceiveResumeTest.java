/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.pipeline;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "layout={0}, oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class ProtoReceiveResumeTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String layout : new String[] { "root", "route", "nested", "partition" }) {
            cases.add(new Object[] { layout, false });
            cases.add(new Object[] { layout, true });
        }

        return cases;
    }

    private final String  layout;
    private final boolean oneSlot;

    public ProtoReceiveResumeTest(String layout, boolean oneSlot) {
        this.layout = layout;
        this.oneSlot = oneSlot;
    }

    @Test
    public void externalEventNeedsNeitherNewInputNorAFullQueue() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.channel.receiveData(1, 2, 3);
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertTrue(fixture.received.isEmpty());
            fixture.gate.open = true;
            assertTrue(fixture.received.isEmpty(), "the readiness change has not been published");
            TestReceiveEvent.publish(fixture.gate.context);
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertEquals(List.of(1, 2, 3), fixture.received);

            TestReceiveEvent.publish(fixture.gate.context);
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertEquals(List.of(1, 2, 3), fixture.received);
        }
    }

    @Test
    public void sendCallbackDefersAndCoalescesReceiveRecovery() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.channel.receiveData(1, 2, 3);
            fixture.channel.sendData(99).get();
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertEquals(List.of(1, 2, 3), fixture.received);
        }
    }

    @Test
    public void standaloneEventDrainsBeforeAnotherTransportRead() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.channel.receiveData(1, 2, 3);
            fixture.channel.fireEvent(Ready.class, new Ready());
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertEquals(List.of(1, 2, 3), fixture.received);
        }
    }

    @Test
    public void resumedEndOfInputReachesDownstreamOnce() throws Throwable {
        try (Fixture fixture = new Fixture()) {
            fixture.channel.receiveData(1, 2, 3);
            fixture.channel.notifyInputClosed();
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertFalse(fixture.channel.isClose());
            fixture.gate.open = true;
            TestReceiveEvent.publish(fixture.gate.context);
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();

            assertEquals(List.of(1, 2, 3), fixture.received);
            assertEquals(1, fixture.gate.ends);
            assertTrue(fixture.channel.isHalfClosed());

            TestReceiveEvent.publish(fixture.gate.context);
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertEquals(1, fixture.gate.ends);
        }
    }

    @Test
    public void sendReadinessResumesDeferredEofInReceiveContext() throws Throwable {
        try (Fixture fixture = new Fixture()) {
            fixture.channel.receiveData(1, 2, 3);
            fixture.channel.notifyInputClosed();
            fixture.channel.sendData(99).get();
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();

            assertEquals(List.of(1, 2, 3), fixture.received);
            assertEquals(1, fixture.gate.ends);
            assertTrue(fixture.channel.isHalfClosed());
        }
    }

    @Test
    public void closeCancelsQueuedInputWithoutResurrectingTheHandler() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.channel.receiveData(1);
            fixture.channel.closeNow();
            fixture.gate.open = true;
            TestReceiveEvent.publish(fixture.gate.context);
            fixture.channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertTrue(fixture.received.isEmpty());
        }
    }

    private final class Fixture implements AutoCloseable {
        private final NetManager      manager  = new NetManager();
        private final Gate            gate     = new Gate();
        private final List<Object>    received = new ArrayList<>();
        private final List<Throwable> failures = new ArrayList<>();
        private final VrtChannel      channel;

        private Fixture() throws Exception {
            ProtoConfig config = new ProtoConfig();
            if (oneSlot) {
                config.setRcvSlotSize(1);
                config.setSndSlotSize(1);
            }
            ProtoInitializer init = ctx -> {
                ctx.addLastDecoder("input", (ProtoHandler<Integer, Integer>) (context, src, dst) -> {
                    while (src.hasMore() && dst.hasSlot()) {
                        dst.offerMessage(src.takeMessage());
                    }
                    return ProtoStatus.Next;
                });
                ctx.addLast("gate", config, this.gate);
            };
            if (StringUtils.equals(layout, "partition")) {
                ProtoInitializer leaf = init;
                init = ctx -> ctx.nextPartition("parts", (context, kind, value) -> PartitionKey.newKey("one"), builder -> builder.byInitializer(leaf));
            } else {
                int depth = StringUtils.equals(layout, "nested") ? 2 : StringUtils.equals(layout, "route") ? 1 : 0;
                for (int i = 0; i < depth; i++) {
                    ProtoInitializer child = init;
                    init = ctx -> ctx.nextRouteAsStatic("route", "one", routes -> routes.branchByInitializer("one", child));
                }
            }
            try {
                this.channel = (VrtChannel) this.manager.connectSync(new VrtSocketAddress(1), init, VrtSoConfig.asServer());
                this.channel.subscribe(p -> p.isInbound() && p.isSuccess(), p -> this.received.add(p.getData()));
                this.channel.subscribe(p -> !p.isSuccess(), p -> this.failures.add(p.getError()));
            } catch (Exception | Error failure) {
                this.manager.shutdown();
                throw failure;
            }
        }

        @Override
        public void close() throws Exception {
            this.manager.shutdown();
            assertTrue(this.failures.isEmpty(), this.failures.toString());
        }
    }

    private static final class Gate implements ProtoDuplex<Integer, Integer, Integer, Integer> {
        private boolean inputClosing;

        private ProtoContext context;
        private boolean      open;
        private boolean      changing;
        private int          ends;

        @Override
        public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) {
            this.context = context;
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
            if (isRcv && event.getData() instanceof SoInputCloseEvent) {
                ((SoInputCloseEvent) event.getData()).defer();
                this.inputClosing = true;
                return false;
            }

            if (event.getData() instanceof Ready) {
                this.ready(context);
            }
            return true;
        }

        private void ready(ProtoContext context) {
            this.changing = true;
            try {
                this.open = true;
                TestReceiveEvent.publish(context);
                TestReceiveEvent.publish(context);
            } finally {
                this.changing = false;
            }
        }

        private ProtoStatus processMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<Integer> rcvUp, ProtoSndQueue<Integer> rcvDown, ProtoRcvQueue<Integer> sndUp, ProtoSndQueue<Integer> sndDown) {
            if (isRcv) {
                assertFalse(this.changing, "receive handler was re-entered before the signal returned");

                while (this.open && rcvUp.hasMore() && rcvDown.hasSlot()) {
                    rcvDown.offerMessage(rcvUp.takeMessage());
                }
            } else if (sndUp.hasMore()) {
                sndUp.skipMessage(sndUp.queueSize());
                this.ready(context);
            }
            return ProtoStatus.Next;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<Integer> rcvUp, ProtoSndQueue<Integer> rcvDown, ProtoRcvQueue<Integer> sndUp, ProtoSndQueue<Integer> sndDown) throws Throwable {
            if (!(isRcv && this.inputClosing)) {
                return this.processMessage(context, isRcv, rcvUp, rcvDown, sndUp, sndDown);
            }

            this.processMessage(context, true, rcvUp, rcvDown, sndUp, sndDown);
            if (rcvUp.hasMore()) {
                return ProtoStatus.Next;
            }

            this.ends++;
            context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
            return ProtoStatus.Next;
        }
    }

    private static final class Ready {
    }
}
