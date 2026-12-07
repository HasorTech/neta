/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.pipeline;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PipelineRoutedInputCloseTest extends PipelineInputCloseTestSupport {
    @Test
    public void routingDrainsActivatedBranchBeforeParentEof() throws Throwable {
        List<Integer> values = new ArrayList<>();
        AtomicInteger ended = new AtomicInteger();
        Finisher active = new Finisher();
        Finisher unused = new Finisher();
        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("route", (ProtoRoutingDataSelector<Integer, Integer>) (ctx, src, dst) -> src.hasMore() ? "used" : null, routes -> {
            routes.branch("used", branch -> branch.nextDecoder("finish", oneSlot(), active));
            routes.branch("unused", branch -> branch.nextDecoder("unused", unused));
        }).nextDecoder("sink", oneSlot(), sink(values, ended)).build();

        try (Fixture fixture = new Fixture(initializer)) {
            fixture.receive(1, 2, 3);
            fixture.channel.notifyInputClosed();

            assertEquals(Arrays.asList(1, 2, 3, 99), values);
            assertEquals(1, active.ends);
            assertEquals(0, unused.ends);
            assertEquals(1, ended.get());
        }
    }

    @Test
    public void partitionDrainsEveryActiveInputBeforeParentEof() throws Throwable {
        List<Integer> values = new ArrayList<>();
        AtomicInteger ended = new AtomicInteger();
        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextPartition("parts", (ctx, kind, value) -> PartitionKey.newKey(String.valueOf((Integer) value % 2)), parts -> parts.byInitializer(ctx -> ctx.addLastDecoder("finish", oneSlot(), new Finisher()))).nextDecoder("sink", oneSlot(), sink(values, ended)).build();

        try (Fixture fixture = new Fixture(initializer)) {
            fixture.receive(1, 2, 3, 4);
            fixture.channel.notifyInputClosed();

            assertEquals(Arrays.asList(1, 3, 99, 2, 4, 99), values);
            assertEquals(1, ended.get());
        }
    }

    @Test
    public void branchAbortDuringFinalDrainClosesTheTransport() throws Throwable {
        for (boolean partition : new boolean[] { false, true }) {
            ProtoHandler<Integer, Integer> abort = new ProtoHandler<Integer, Integer>() {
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
                    return ProtoStatus.Abort;
                }
            };
            ProtoInitializer initializer = partition ? ProtoHelper.typed(Integer.class, Integer.class).nextPartition("parts", (ctx, kind, value) -> PartitionKey.newKey("part"), parts -> parts.byInitializer(ctx -> ctx.addLastDecoder("abort", abort))).build() : ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("route", (ProtoRoutingDataSelector<Integer, Integer>) (ctx, src, dst) -> "used", routes -> routes.branch("used", branch -> branch.nextDecoder("abort", abort))).build();

            try (Fixture fixture = new Fixture(initializer)) {
                fixture.receive(1);
                fixture.channel.notifyInputClosed();
                assertTrue(fixture.channel.isClose(), "partition=" + partition);
            }
        }
    }

    @Test
    public void routedDeferredEofErrorResumesAfterANonFullConsumerDrains() throws Throwable {
        this.verifyDeferredError(true);
    }
}
