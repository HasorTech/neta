/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

class PartitionSendRecoveryTest {
    @Test
    void nestedEncoderFinishesOneWriteWithoutAnotherMessageOrClose() throws Exception {
        var slots = new ProtoConfig();
        slots.setSndSlotSize(1);
        ProtoHandler<ByteBuf, ByteBuf> split = (ctx, src, dst) -> {
            while (src.hasMore() && dst.hasSlot()) {
                var input = src.peekMessage();
                dst.offerMessage(ByteBuf.wrap(new byte[] { input.readByte() }));
                if (input.readableBytes() == 0) {
                    src.skipMessage(1);
                }
            }
            return ProtoStatus.Next;
        };

        ProtoInitializer app = ctx -> ctx.nextPartition("groups", slots, (c, kind, data) -> PartitionKey.newKey("one"), groups -> {
            groups.byInitializer(child -> child.nextRouteAsStatic("route", slots, "split", routes -> {
                routes.branchByInitializer("split", branch -> branch.addLastEncoder("bytes", slots, split));
            }));
        });

        try (var neta = new NetManager()) {
            var channel = neta.connectSync(new VrtSocketAddress(1), app, VrtSoConfig.asServer());
            var output = new ArrayList<Integer>();
            channel.subscribe(PlayLoad::isOutbound, p -> {
                ByteBuf bytes = (ByteBuf) p.getData();
                output.add((int) bytes.getUInt8(bytes.readerIndex()));
            });
            channel.sendData(ByteBuf.wrap(new byte[] { 1, 2, 3 })).get(3, TimeUnit.SECONDS);
            channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            assertEquals(List.of(1, 2, 3), output);
        }
    }
}
