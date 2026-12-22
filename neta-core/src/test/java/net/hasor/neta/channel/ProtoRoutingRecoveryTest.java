/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "receive={0}, depth={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class ProtoRoutingRecoveryTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { true, 0 }, new Object[] { false, 0 }, new Object[] { true, 1 }, new Object[] { false, 1 }, new Object[] { true, 2 }, new Object[] { false, 2 });
    }

    private final boolean receive;
    private final int     depth;

    public ProtoRoutingRecoveryTest(boolean receive, int depth) {
        this.receive = receive;
        this.depth = depth;
    }

    @Test
    public void internalQueueRecoveryDoesNotRequireAnotherParentMessage() throws Throwable {
        this.checkRecovery(false);
    }

    @Test
    public void emptyRoundResumesABlockedBranchWithoutNewData() throws Throwable {
        this.checkRecovery(true);
    }

    private void checkRecovery(boolean blocked) throws Throwable {
        AtomicBoolean open = new AtomicBoolean(!blocked);
        ProtoConfig limits = new ProtoConfig();
        limits.setRcvSlotSize(1);
        limits.setSndSlotSize(1);
        ProtoHandler<ByteBuf, ByteBuf> split = (context, src, dst) -> {
            while (src.hasMore() && dst.hasSlot()) {
                ByteBuf source = src.peekMessage();
                dst.offerMessage(ByteBuf.wrap(new byte[] { (byte) source.readUInt8() }));
                source.markReader();
                if (source.readableBytes() == 0) {
                    src.skipMessage(1);
                }
            }
            return ProtoStatus.Next;
        };
        ProtoInitializer initializer = ctx -> {
            ctx.addLast("split", limits, new ProtoDuplexHandlerWrap<>(split, split));
            ProtoHandler<ByteBuf, ByteBuf> gate = (context, src, dst) -> open.get() ? pass(context, src, dst) : ProtoStatus.Next;
            ctx.addLast("pass", limits, new ProtoDuplexHandlerWrap<>(gate, gate));
        };

        for (int i = 0; i < this.depth; i++) {
            ProtoInitializer child = initializer;
            initializer = ctx -> {
                ProtoRoutingDuplex<ByteBuf, ByteBuf> route = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<ByteBuf, ByteBuf>) (context, src, dst) -> "one");
                route.addBranch("one", child);
                ctx.addLast("route", limits, route);
            };
        }
        NetManager manager = new NetManager();
        ByteBuf input = ByteBuf.wrap(new byte[] { 1, 2, 3, 4 });
        List<Integer> output = new ArrayList<>();
        List<Throwable> errors = new ArrayList<>();
        List<ByteBuf> received = new ArrayList<>();
        List<ByteBuf> owned = new ArrayList<>();

        try {
            VrtSoConfig transport = VrtSoConfig.asServer();
            transport.setRcvSlotSize(1);
            transport.setSndSlotSize(1);
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), initializer, transport);
            channel.subscribe(payload -> payload.isOutbound() != this.receive, payload -> {
                if (payload.isSuccess()) {
                    ByteBuf bytes = (ByteBuf) payload.getData();
                    if (this.receive) {
                        received.add(bytes.retain());
                        owned.add(bytes);
                    }
                    try {
                        for (int i = bytes.readerIndex(); i < bytes.writerIndex(); i++) {
                            output.add((int) bytes.getUInt8(i));
                        }
                    } finally {
                        if (this.receive) {
                            owned.remove(bytes);
                            bytes.release();
                        }
                    }
                } else {
                    errors.add(payload.getError());
                }
            });
            if (this.receive) {
                channel.receiveData(input);
            } else {
                channel.sendData(input).get();
            }
            if (blocked) {
                long allocations = ByteBufAllocator.DEFAULT.metric().totalActiveAllocations();
                for (int i = 0; i < 100; i++) {
                    this.emptyRound(channel);
                    assertTrue(errors.isEmpty(), errors.toString());
                    assertTrue(output.isEmpty(), output.toString());
                    assertEquals(allocations, ByteBufAllocator.DEFAULT.metric().totalActiveAllocations());
                }
                open.set(true);
                this.emptyRound(channel);
            }

            channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertTrue(errors.isEmpty(), errors.toString());
            assertEquals(List.of(1, 2, 3, 4), output);
            assertEquals(0, input.refCnt());
            for (ByteBuf bytes : received)
                assertEquals(1, bytes.refCnt(), "subscriber retained an inbound message");
        } finally {
            manager.shutdown();
            for (ByteBuf bytes : owned)
                bytes.release();
            for (ByteBuf bytes : received)
                bytes.release();
        }
    }

    private void emptyRound(VrtChannel channel) throws Exception {
        if (this.receive) {
            channel.receiveData();
        } else {
            channel.flush().get();
        }
    }

    private static ProtoStatus pass(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
        while (src.hasMore() && dst.hasSlot()) {
            dst.offerMessage(src.takeMessage());
        }
        return ProtoStatus.Next;
    }
}
