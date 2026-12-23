/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.data.ProtoRcvData;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoRcvQueueView;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "topology={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class NetChannelGracefulDrainTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "root" }, new Object[] { "route" }, new Object[] { "partition" }, new Object[] { "nested" });
    }

    private final String topology;

    public NetChannelGracefulDrainTest(String topology) {
        this.topology = topology;
    }

    @Test
    public void gracefulCloseWaitsForTheProtocolSendQueue() throws Throwable {
        checkDrain(false);
    }

    @Test
    public void gracefulCloseWaitsForAnOwnedQueueView() throws Throwable {
        checkDrain(true);
    }

    @Test
    public void forceCloseStillDiscardsBlockedOutput() throws Throwable {
        NetManager neta = new NetManager();
        ByteBuf body = ByteBufAllocator.DEFAULT.buffer(4, 4);
        body.writeBytes("body".getBytes(StandardCharsets.US_ASCII));
        Gate gate = new Gate(true);
        try {
            VrtChannel channel = open(neta, gate);
            channel.sendData(body).get();
            channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertEquals(1, body.refCnt());

            channel.closeNow();

            assertEquals(0, body.refCnt());
            assertEquals(List.of("closed"), gate.events);
        } finally {
            neta.shutdown();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void gracefulCloseAllowsTheCloseCallbackToSendItsFarewell() throws Throwable {
        NetManager neta = new NetManager();
        Gate gate = new Gate(false);
        gate.open = true;
        gate.sendFarewell = true;
        List<String> output = new ArrayList<>();
        try {
            VrtChannel channel = open(neta, gate);
            channel.subscribe(payload -> payload.isOutbound() && payload.isSuccess(), payload -> {
                if (payload.getData() instanceof ByteBuf bytes) {
                    output.add(bytes.getString(bytes.readerIndex(), bytes.readableBytes(), StandardCharsets.US_ASCII));
                }
            });
            channel.sendData(ByteBuf.wrap("body".getBytes(StandardCharsets.US_ASCII))).get();
            channel.close().get(5, TimeUnit.SECONDS);
            assertNotNull(gate.farewell);
            gate.farewell.get(1, TimeUnit.SECONDS);
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);

            assertEquals(List.of("body", "bye"), output);
            assertEquals(0, gate.farewellData.refCnt());
        } finally {
            neta.shutdown();
            if (gate.farewellData != null && gate.farewellData.refCnt() > 0) {
                gate.farewellData.release();
            }
        }
    }

    @Test
    public void rejectedEncodedSendReleasesItsOwnedOutput() throws Throwable {
        NetManager neta = new NetManager();
        ByteBuf source = ByteBuf.wrap(new byte[] { 1, 2, 3 });

        try {
            NetChannel channel = open(neta, new Gate(false));
            channel.closeNow();
            Future<?> result = channel.sendEncoded(new Object[] { source });
            assertTrue(result.isDone());
            assertInstanceOf(SoCloseException.class, result.getCause());
            assertEquals(0, source.refCnt());
            assertTrue(channel.wContext.isEmpty());
        } finally {
            neta.shutdown();
            if (source.refCnt() > 0) {
                source.release();
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void gracefulDrainDoesNotAdmitLaterApplicationSends() throws Throwable {
        NetManager neta = new NetManager();
        Gate gate = new Gate(false);
        ByteBuf body = ByteBuf.wrap("body".getBytes(StandardCharsets.US_ASCII));
        ByteBuf application = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf encoded = ByteBuf.wrap(new byte[] { 2 });

        try {
            NetChannel channel = open(neta, gate);
            channel.sendData(body).get();
            Future<?> closed = channel.close();
            assertTrue(gate.closeAttempt.await(3, TimeUnit.SECONDS));
            assertFalse(closed.isDone());

            Future<?> refused = channel.sendData(application);
            assertTrue(refused.isDone());
            assertInstanceOf(SoCloseException.class, refused.getCause());
            assertEquals(1, application.refCnt(), "rejected application input remains caller-owned");

            Future<?> refusedEncoded = channel.sendEncoded(new Object[] { encoded });
            assertTrue(refusedEncoded.isDone());
            assertInstanceOf(SoCloseException.class, refusedEncoded.getCause());
            assertEquals(0, encoded.refCnt(), "encoded output is already owned by the pipeline");
            gate.open = true;
            closed.get(3, TimeUnit.SECONDS);
            assertEquals(0, body.refCnt());
        } finally {
            gate.open = true;
            neta.shutdown();
            application.release();
            if (encoded.refCnt() > 0) {
                encoded.release();
            }
        }
    }

    private void checkDrain(boolean view) throws Throwable {
        long allocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
        ByteBuf body = ByteBufAllocator.DEFAULT.buffer(4, 4);
        body.writeBytes("body".getBytes(StandardCharsets.US_ASCII));
        Gate gate = new Gate(view);
        try (CloseTaskProbe probe = new CloseTaskProbe()) {
            VrtChannel channel = probe.connect(initializer(gate), VrtSoConfig.asServer());
            List<String> delivered = new java.util.ArrayList<>();
            channel.subscribe(payload -> payload.isOutbound() && payload.isSuccess(), payload -> {
                if (payload.getData() instanceof ByteBuf bytes) {
                    delivered.add(bytes.getString(bytes.readerIndex(), bytes.readableBytes(), StandardCharsets.US_ASCII));
                }
            });
            channel.sendData(body).get();
            long blockedAllocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
            CloseTaskProbe.Attempt closing = probe.start(channel);

            for (int i = 0; i < 100; i++) {
                assertEquals(DefaultSoTask.SoTaskStatus.Continue, closing.step());
                assertFalse(closing.isClosed(), "protocol output was discarded");
                assertTrue(gate.events.isEmpty(), "close event overtook data: " + gate.events);
                assertEquals(1, body.refCnt());
                assertEquals(blockedAllocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
            }
            gate.open = true;
            for (int i = 0; i < 100 && !closing.isClosed(); i++) {
                closing.step();
            }

            assertTrue(closing.isClosed());
            channel.whenEventsDelivered().get(3, TimeUnit.SECONDS);
            assertEquals(List.of("body"), delivered);
            assertEquals(List.of("farewell", "closed"), gate.events);
            assertEquals(0, body.refCnt());
        }

        assertEquals(allocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
    }

    private VrtChannel open(NetManager neta, Gate gate) throws Throwable {
        return (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer(gate), VrtSoConfig.asServer());
    }

    private ProtoInitializer initializer(Gate gate) {
        ProtoConfig limits = new ProtoConfig();
        limits.setSndSlotSize(1);
        ProtoInitializer initialize = context -> context.addLastEncoder("gate", limits, gate);
        if (StringUtils.equals(this.topology, "partition") || StringUtils.equals(this.topology, "nested")) {
            ProtoInitializer child = initialize;
            initialize = context -> {
                ProtoPartitionDuplex<ByteBuf, ByteBuf> partition = new ProtoPartitionDuplex<>((ctx, kind, value) -> PartitionKey.newKey("one"));
                partition.configDuplexer(null, child, null);
                context.addLast("partition", limits, partition);
            };
        }
        if (StringUtils.equals(this.topology, "route") || StringUtils.equals(this.topology, "nested")) {
            ProtoInitializer child = initialize;
            initialize = context -> {
                ProtoRoutingDuplex<ByteBuf, ByteBuf> route = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<ByteBuf, ByteBuf>) (ctx, src, dst) -> "one");
                route.addBranch("one", child);
                context.addLast("route", limits, route);
            };
        }
        return initialize;
    }

    private static final class Gate implements ProtoHandler<ByteBuf, ByteBuf> {
        private final    boolean                    view;
        private final    List<String>               events       = new ArrayList<>();
        private final    CountDownLatch             closeAttempt = new CountDownLatch(1);
        private          ProtoRcvQueueView<ByteBuf> held;
        private volatile boolean                    open;
        private          boolean                    sendFarewell;
        private          Future<?>                  farewell;
        private          ByteBuf                    farewellData;

        private Gate(boolean view) {
            this.view = view;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
            if (!this.open && context.getChannel().isClose()) {
                this.closeAttempt.countDown();
            }
            if (this.view && this.held == null && src.hasMore()) {
                src.drainToQueue("held", 1);
                this.held = src.queueView("held");
            }
            if (this.open) {
                ProtoRcvData<ByteBuf> pending = this.held != null ? this.held : src;
                while (pending.hasMore() && dst.hasSlot()) {
                    assertTrue(dst.offerMessage(pending.takeMessage()));
                }
            }
            return ProtoStatus.Next;
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() == SoCloseEvent.INSTANCE) {
                this.events.add("farewell");
                if (this.sendFarewell) {
                    this.farewellData = ByteBuf.wrap("bye".getBytes(StandardCharsets.US_ASCII));
                    this.farewell = context.sendData(this.farewellData);
                }
            }
            return true;
        }

        @Override
        public void onClose(ProtoContext context) {
            this.events.add("closed");
        }
    }
}
