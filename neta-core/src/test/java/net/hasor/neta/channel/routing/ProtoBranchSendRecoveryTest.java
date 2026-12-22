/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.routing;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "depth={0}, flush={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class ProtoBranchSendRecoveryTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { 0, false }, new Object[] { 0, true }, new Object[] { 1, false }, new Object[] { 1, true }, new Object[] { 2, false }, new Object[] { 2, true });
    }

    private final int     depth;
    private final boolean flush;

    public ProtoBranchSendRecoveryTest(int depth, boolean flush) {
        this.depth = depth;
        this.flush = flush;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void applicationSendDrainsReceiveRecoveryWithoutAnotherNetworkEvent() throws Exception {
        ProtoConfig limits = new ProtoConfig();
        limits.setRcvSlotSize(1);
        limits.setSndSlotSize(1);
        AtomicBoolean open = new AtomicBoolean();
        AtomicBoolean wake = new AtomicBoolean();
        ProtoContext[] application = new ProtoContext[1];
        ProtoInitializer initializer = ctx -> {
            ctx.addLastDecoder("gate", limits, (ProtoHandler<ByteBuf, ByteBuf>) (context, src, dst) -> {
                application[0] = context;
                while (open.get() && src.hasMore() && dst.hasSlot())
                    dst.offerMessage(src.takeMessage());

                return ProtoStatus.Next;
            });
            ctx.addLastEncoder("send", limits, (ProtoHandler<ByteBuf, ByteBuf>) (context, src, dst) -> {
                if (wake.getAndSet(false)) {
                    open.set(true);
                    TestReceiveEvent.publish(context);
                }
                while (src.hasMore() && dst.hasSlot())
                    dst.offerMessage(src.takeMessage());

                return ProtoStatus.Next;
            });
        };

        for (int i = 0; i < this.depth; i++) {
            ProtoInitializer child = initializer;
            initializer = ctx -> ctx.<ByteBuf, ByteBuf>nextRouteAsStatic("route", limits, "one", routes -> routes.branchByInitializer("one", child));
        }
        NetManager manager = new NetManager();
        ByteBuf input = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf output = this.flush ? null : ByteBuf.wrap(new byte[] { 2 });
        List<Integer> received = new ArrayList<>();
        List<Integer> sent = new ArrayList<>();
        List<Throwable> errors = new ArrayList<>();

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());
            channel.subscribe(payload -> true, payload -> {
                if (!payload.isSuccess()) {
                    errors.add(payload.getError());
                } else {
                    ByteBuf bytes = (ByteBuf) payload.getData();
                    (payload.isOutbound() ? sent : received).add((int) bytes.getUInt8(bytes.readerIndex()));
                    if (payload.isInbound()) {
                        bytes.release();
                    }
                }
            });
            channel.receiveData(input);
            channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();

            assertNotNull(application[0]);
            assertTrue(received.isEmpty());

            wake.set(true);
            if (this.flush) {
                application[0].flush().get();
            } else {
                application[0].sendData(output).get();
            }

            channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertTrue(errors.isEmpty(), errors.toString());
            assertEquals(List.of(1), received);
            assertEquals(this.flush ? List.of() : List.of(2), sent);
            assertEquals(0, input.refCnt());
            if (output != null) {
                assertEquals(0, output.refCnt());
            }
        } finally {
            manager.shutdown();
        }
    }
}
