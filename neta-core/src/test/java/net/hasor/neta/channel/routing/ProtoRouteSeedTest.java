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
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ProtoRouteSeedTest extends ProtoRoutingTestSupport {
    @Test
    public void immediateSwitchDeliversSeedAfterSingleSlotRecoveryWithoutAnotherRead() throws Throwable {
        ProtoConfig single = new ProtoConfig();
        single.setRcvSlotSize(1);
        List<Integer> received = new ArrayList<>();
        ProtoInitializer initializer = ctx -> {
            var routes = ProtoHelper.<Integer, Integer>typedRoutingAsStatic((context, input, output) -> "alpha");
            var control = routes.control();
            routes.branchByInitializer("alpha", branch -> {
                branch.addLastDecoder("forward", single, (ProtoHandler<Integer, Integer>) (context, src, dst) -> {
                    if (src.hasMore() && dst.hasSlot()) {
                        dst.offerMessage(src.takeMessage());
                    }
                    return ProtoStatus.Next;
                });
                branch.addLastDecoder("switch", single, (ProtoHandler<Integer, Integer>) (context, src, dst) -> {
                    if (src.hasMore()) {
                        // Taking the only queued message also schedules recovery for alpha.
                        control.switchRoute("beta", src.takeMessage());
                    }
                    return ProtoStatus.Next;
                });
            });
            routes.branchByInitializer("beta", branch -> branch.addLastDecoder("seed", (ProtoHandler<Integer, Integer>) (context, src, dst) -> {
                if (control.hasSeed()) {
                    dst.offerMessage((Integer) control.takeSeed());
                }
                return ProtoStatus.Next;
            }));
            ctx.addLast("router", routes.build());
        };

        try (NetManager manager = new NetManager()) {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
            channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> received.add((Integer) data.getData()));
            channel.receiveData(10);
            Assertions.assertEquals(List.of(10), received);
        }
    }

    @Test
    public void switchRouteWithSeed_shouldExposeOneShotSeedInSameRouterEntry() throws Throwable {
        List<String> stepLog = new ArrayList<>();
        List<Object> received = new ArrayList<>();

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("router", (ctx, rcvUp, rcvDown) -> rcvUp.queueSize() == 0 ? null : "alpha", r -> {
            ProtoRoutingControl routingControl = r.control();
            r.branch("alpha", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("alpha", new SeedSwitchHandler(routingControl, "beta", stepLog)));
            r.branch("beta", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("beta", new SeedAwareHandler(routingControl, stepLog)));
        }).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> received.add(data.getData()));

        channel.receiveData(10);

        Assertions.assertTrue(received.isEmpty());
        Assertions.assertEquals(3, stepLog.size());
        Assertions.assertEquals("alpha-switch", stepLog.get(0));
        Assertions.assertEquals("beta-hasSeed=true", stepLog.get(1));
        Assertions.assertEquals("beta-seed=1010", stepLog.get(2));

        channel.receiveData(20);

        Assertions.assertEquals(1, received.size());
        Assertions.assertEquals(20, received.get(0));
        Assertions.assertEquals(5, stepLog.size());
        Assertions.assertEquals("beta-hasSeed=false", stepLog.get(3));
        Assertions.assertEquals("beta-seed=null", stepLog.get(4));
    }

    @Test
    public void switchRouteNextTickWithSeed_shouldExposeSeedOnNextRouterEntry() throws Throwable {
        List<String> stepLog = new ArrayList<>();
        List<Object> received = new ArrayList<>();

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("router", (ctx, rcvUp, rcvDown) -> rcvUp.queueSize() == 0 ? null : "alpha", r -> {
            ProtoRoutingControl routingControl = r.control();
            r.branch("alpha", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("alpha", new SeedSwitchHandler(routingControl, "beta", true, stepLog)));
            r.branch("beta", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("beta", new SeedAwareHandler(routingControl, stepLog)));
        }).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> received.add(data.getData()));

        channel.receiveData(10);

        Assertions.assertTrue(received.isEmpty());
        Assertions.assertEquals(1, stepLog.size());
        Assertions.assertEquals("alpha-switch", stepLog.get(0));

        channel.receiveData(20);

        Assertions.assertEquals(1, received.size());
        Assertions.assertEquals(20, received.get(0));
        Assertions.assertEquals(3, stepLog.size());
        Assertions.assertEquals("beta-hasSeed=true", stepLog.get(1));
        Assertions.assertEquals("beta-seed=1010", stepLog.get(2));
    }

    @Test
    public void switchRouteWithSeedMultipleTimes_shouldExposeOnlyLastSeed() throws Throwable {
        List<String> stepLog = new ArrayList<>();

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("router", (ctx, rcvUp, rcvDown) -> rcvUp.queueSize() == 0 ? null : "alpha", r -> {
            ProtoRoutingControl routingControl = r.control();
            r.branch("alpha", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("alpha", onNextValue(() -> {
                routingControl.switchRoute("beta", 1010);
                routingControl.switchRoute("gamma", 2020);
            })));
            r.branch("beta", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("beta", new SeedAwareHandler(routingControl, stepLog)));
            r.branch("gamma", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("gamma", new SeedAwareHandler(routingControl, stepLog, "gamma")));
        }).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        channel.receiveData(10);

        Assertions.assertEquals(2, stepLog.size());
        Assertions.assertEquals("gamma-hasSeed=true", stepLog.get(0));
        Assertions.assertEquals("gamma-seed=2020", stepLog.get(1));
    }

    @Test
    public void switchRouteNextTickWithSeedMultipleTimes_shouldExposeOnlyLastSeedOnNextEntry() throws Throwable {
        List<String> stepLog = new ArrayList<>();
        List<Object> received = new ArrayList<>();

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("router", (ctx, rcvUp, rcvDown) -> rcvUp.queueSize() == 0 ? null : "alpha", r -> {
            ProtoRoutingControl routingControl = r.control();
            r.branch("alpha", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("alpha", onNextValue(() -> {
                routingControl.switchRouteNextTick("beta", 1010);
                routingControl.switchRouteNextTick("gamma", 2020);
            })));
            r.branch("beta", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("beta", new SeedAwareHandler(routingControl, stepLog)));
            r.branch("gamma", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("gamma", new SeedAwareHandler(routingControl, stepLog, "gamma")));
        }).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> received.add(data.getData()));

        channel.receiveData(10);

        Assertions.assertTrue(received.isEmpty());
        Assertions.assertTrue(stepLog.isEmpty());

        channel.receiveData(20);

        Assertions.assertEquals(1, received.size());
        Assertions.assertEquals(20, received.get(0));
        Assertions.assertEquals(2, stepLog.size());
        Assertions.assertEquals("gamma-hasSeed=true", stepLog.get(0));
        Assertions.assertEquals("gamma-seed=2020", stepLog.get(1));
    }

    @Test
    public void switchRouteWithSeed_shouldReleaseOverriddenSeedAndExposeLatestSeed() throws Throwable {
        ByteBuf seedA = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf seedB = ByteBuf.wrap(new byte[] { 2 });
        List<String> stepLog = new ArrayList<>();

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("router", (ctx, rcvUp, rcvDown) -> rcvUp.queueSize() == 0 ? null : "alpha", r -> {
            ProtoRoutingControl routingControl = r.control();
            r.branch("alpha", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("alpha", onNextValue(() -> routingControl.switchRouteNextTick("beta", seedA))));
            r.branch("beta", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("beta", onNextValue(() -> {
                stepLog.add("beta-override-old=" + routingControl.hasSeed());
                routingControl.switchRouteNextTick("gamma", seedB);
            })));
            r.branch("gamma", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("gamma", new ByteBufSeedObserveHandler(routingControl, stepLog)));
        }).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
        List<Object> received = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> received.add(data.getData()));

        channel.receiveData(10);
        Assertions.assertEquals(1, seedA.refCnt());

        channel.receiveData(20);

        Assertions.assertEquals(0, seedA.refCnt());
        Assertions.assertEquals(1, seedB.refCnt());

        channel.receiveData(30);

        Assertions.assertEquals(0, seedB.refCnt());
        Assertions.assertEquals(1, received.size());
        Assertions.assertEquals(30, received.get(0));
        Assertions.assertEquals(2, stepLog.size());
        Assertions.assertEquals("beta-override-old=true", stepLog.get(0));
        Assertions.assertEquals("gamma-seedRefCnt=1", stepLog.get(1));
    }

    @Test
    public void removeSeed_shouldClearAndReleaseVisibleSeed() throws Throwable {
        ByteBuf seed = ByteBuf.wrap(new byte[] { 7 });
        List<String> stepLog = new ArrayList<>();

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("router", (ctx, rcvUp, rcvDown) -> rcvUp.queueSize() == 0 ? null : "alpha", r -> {
            ProtoRoutingControl routingControl = r.control();
            r.branch("alpha", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("alpha", onNextValue(() -> routingControl.switchRouteNextTick("beta", seed))));
            r.branch("beta", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("beta", new SeedRemoveHandler(routingControl, stepLog)));
        }).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        channel.receiveData(10);
        Assertions.assertEquals(1, seed.refCnt());

        channel.receiveData(20);

        Assertions.assertEquals(0, seed.refCnt());
        Assertions.assertEquals(2, stepLog.size());
        Assertions.assertEquals("beta-beforeRemove=true", stepLog.get(0));
        Assertions.assertEquals("beta-afterRemove=false", stepLog.get(1));
    }
}
