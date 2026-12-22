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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class ProtoRoutingModeTest extends ProtoRoutingTestSupport {
    @Test
    public void staticMode_initialRouteKeepsPipelineTypes() throws Throwable {
        List<String> received = new ArrayList<>();
        ProtoInitializer initializer = pipe -> pipe//
                .<String, String>nextRouteAsStatic("router", new ProtoConfig(), "B", routes -> {
                    routes.branch("A", b -> b.nextDecoder("tag", tag("A")));
                    routes.branch("B", b -> b.nextDecoder("tag", tag("B")));
                }).nextDecoder("collect", (ctx, source, target) -> {
                    while (source.hasMore()) {
                        received.add(source.takeMessage());
                    }
                    return ProtoStatus.Next;
                });

        try (NetManager neta = new NetManager()) {
            VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
            channel.receiveDataAndReturning("1", "2");
            Assertions.assertEquals(List.of("B=1", "B=2"), received);
        }
    }

    @Test
    public void staticMode_rejectsBlankInitialRoute() throws Exception {
        try (NetManager neta = new NetManager()) {
            neta.connectSync(new VrtSocketAddress(1), ctx -> {
                Assertions.assertThrows(IllegalArgumentException.class, () -> ctx.nextRouteAsStatic("router", " ", routes -> {
                }));
            }, new VrtSoConfig());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { -1, 1 })
    public void realtimeMode_routesEachMessageInOneBatch(int slots) throws Throwable {
        ProtoConfig downstream = new ProtoConfig();
        downstream.setRcvSlotSize(slots);
        List<String> received = new ArrayList<>();
        ProtoInitializer initializer = pipe -> pipe//
                .<String, String>nextRouteAsRealtime("router", (ctx, input, output) -> {
                    return input.hasMore() ? input.peekMessage().substring(0, 1) : null;
                }, routes -> {
                    routes.branch("A", b -> b.nextDecoder("tag", tag("A")));
                    routes.branch("B", b -> b.nextDecoder("tag", tag("B")));
                }).nextDecoder("collect", downstream, (ctx, source, target) -> {
                    while (source.hasMore()) {
                        received.add(source.takeMessage());
                    }
                    return ProtoStatus.Next;
                });

        try (NetManager neta = new NetManager()) {
            VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
            channel.receiveDataAndReturning("A:1", "B:2", "A:3");
            Assertions.assertEquals(List.of("A=A:1", "B=B:2", "A=A:3"), received);
        }
    }

    private static ProtoHandler<String, String> tag(String branch) {
        return (context, source, target) -> {
            while (source.hasMore() && target.hasSlot()) {
                target.offerMessage(branch + "=" + source.takeMessage());
            }
            return ProtoStatus.Next;
        };
    }

    @Test
    public void realtimeMode_recomputeRouteForEveryInboundMessage() throws Throwable {
        RecordHandler.reset();
        ProtoInitializer initializer = pipe -> pipe//
                .<Integer, Integer>nextRouteAsRealtime("router", (ctx, rcvUp, rcvDown) -> {
                    if (rcvUp.queueSize() == 0) {
                        return null;
                    }

                    Integer value = rcvUp.peekMessage();
                    return value != null && value % 2 == 0 ? "even" : "odd";
                }, router -> {
                    router.branch("even", c -> c.nextDecoder("even", new RecordHandler("even")));
                    router.branch("odd", c -> c.nextDecoder("odd", new RecordHandler("odd")));
                });

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
        List<Object> received = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, data -> received.add(data.getData()));

        channel.receiveData(2);
        channel.receiveData(3);

        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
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
        channel.subscribe(PlayLoad::isInbound, data -> received.add(data.getData()));

        channel.receiveData(7);

        Assertions.assertEquals(1, RecordHandler.activeCount("odd"));
        Assertions.assertEquals(0, RecordHandler.activeCount("even"));
        Assertions.assertEquals(1, RecordHandler.messageCount("odd"));
        Assertions.assertEquals(0, RecordHandler.messageCount("even"));
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        Assertions.assertEquals(1, received.size());
        Assertions.assertEquals(7, received.get(0));
    }
}
