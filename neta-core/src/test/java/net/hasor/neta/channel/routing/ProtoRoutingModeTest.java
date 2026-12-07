/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.routing;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ProtoRoutingModeTest extends ProtoRoutingTestSupport {
    @Test
    public void realtimeMode_recomputeRouteForEveryInboundMessage() throws Throwable {
        RecordHandler.reset();
        ProtoInitializer initializer = ProtoHelper   //
                .typed(Integer.class, Integer.class) //
                .<Integer, Integer>nextRouteAsRealtime("router", (ctx, rcvUp, rcvDown) -> {
                    if (rcvUp.queueSize() == 0) {
                        return null;
                    }

                    Integer value = rcvUp.peekMessage();
                    return value != null && value % 2 == 0 ? "even" : "odd";
                }, router -> {
                    router.branch("even", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("even", new RecordHandler("even")));
                    router.branch("odd", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("odd", new RecordHandler("odd")));
                }).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
        List<Object> received = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> received.add(data.getData()));

        channel.receiveData(2);
        channel.receiveData(3);

        Assertions.assertEquals(2, received.size());
        Assertions.assertEquals(2, received.get(0));
        Assertions.assertEquals(3, received.get(1));
        Assertions.assertEquals(1, RecordHandler.activeCount("even"));
        Assertions.assertEquals(1, RecordHandler.activeCount("odd"));
        Assertions.assertEquals(1, RecordHandler.messageCount("even"));
        Assertions.assertEquals(1, RecordHandler.messageCount("odd"));
    }

    @Test
    public void staticMode_onlySelectedBranchReceivesOnActive() throws Throwable {
        RecordHandler.reset();
        ProtoRoutingDuplex<Integer, Integer> router = new ProtoRoutingDuplex<>(ProtoRoutingMode.STATIC, (ctx, rcvUp, rcvDown) -> {
            if (rcvUp.queueSize() == 0) {
                return null;
            }

            Integer value = rcvUp.peekMessage();
            return value != null && value % 2 == 0 ? "even" : "odd";
        });
        router.addBranch("even", c -> c.addLastDecoder("even", new RecordHandler("even")));
        router.addBranch("odd", c -> c.addLastDecoder("odd", new RecordHandler("odd")));
        router.activateBranch("odd");

        ProtoInitializer initializer = ctx -> ctx.addLast("router", router);
        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
        List<Object> received = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> received.add(data.getData()));

        channel.receiveData(7);

        Assertions.assertEquals(1, RecordHandler.activeCount("odd"));
        Assertions.assertEquals(0, RecordHandler.activeCount("even"));
        Assertions.assertEquals(1, RecordHandler.messageCount("odd"));
        Assertions.assertEquals(0, RecordHandler.messageCount("even"));
        Assertions.assertEquals(1, received.size());
        Assertions.assertEquals(7, received.get(0));
    }
}
