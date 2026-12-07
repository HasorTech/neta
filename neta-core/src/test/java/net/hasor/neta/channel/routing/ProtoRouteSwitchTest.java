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

public class ProtoRouteSwitchTest extends ProtoRoutingTestSupport {
    @Test
    public void switchingBackToActivatedBranch_firesRouteEventInsteadOfSecondOnActive() throws Throwable {
        SwitchHandler.reset();
        List<String> routeEvents = new ArrayList<>();
        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("router", (ProtoRoutingDataSelector<Integer, Integer>) (ctx, rcvUp, rcvDown) -> {
            if (rcvUp.queueSize() == 0) {
                return null;
            }
            return "alpha";
        }, r -> {
            ProtoRoutingControl routingControl = r.control();
            r.branch("alpha", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("alpha", new SwitchHandler("alpha", 10, "beta", routingControl, routeEvents)));
            r.branch("beta", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("beta", new SwitchHandler("beta", 20, "alpha", routingControl, routeEvents)));
        }).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
        List<Object> received = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> received.add(data.getData()));

        channel.receiveData(10);
        channel.receiveData(20);
        channel.receiveData(30);

        Assertions.assertEquals(3, received.size());
        Assertions.assertEquals(10, received.get(0));
        Assertions.assertEquals(20, received.get(1));
        Assertions.assertEquals(30, received.get(2));
        Assertions.assertEquals(1, SwitchHandler.activeCount("alpha"));
        Assertions.assertEquals(1, SwitchHandler.activeCount("beta"));
        Assertions.assertEquals(1, routeEvents.size());
        Assertions.assertEquals("beta->alpha", routeEvents.get(0));
    }

    @Test
    public void nestedRouter_prefersNearestRoutingControl() throws Throwable {
        SwitchHandler.reset();
        List<String> routeEvents = new ArrayList<>();
        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("outer", (ProtoRoutingDataSelector<Integer, Integer>) (ctx, rcvUp, rcvDown) -> {
            if (rcvUp.queueSize() == 0) {
                return null;
            }
            return "nested";
        }, r -> {
            r.branch("nested", branch -> {
                branch.nextRouteAsStatic("inner", (ProtoRoutingDataSelector<Integer, Integer>) (ctx2, rcvUp2, rcvDown2) -> {
                    if (rcvUp2.queueSize() == 0) {
                        return null;
                    }
                    return "left";
                }, r2 -> {
                    ProtoRoutingControl innerControl = r2.control();
                    r2.branch("left", (ProtoBuilder<Integer, Integer> c2) -> {
                        c2.nextDecoder("left", new SwitchHandler("left", 10, "right", innerControl, routeEvents));
                    });
                    r2.branch("right", (ProtoBuilder<Integer, Integer> c2) -> {
                        c2.nextDecoder("right", new SwitchHandler("right", Integer.MIN_VALUE, "right", innerControl, routeEvents));
                    });
                });
            });
        }).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
        List<Object> received = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> received.add(data.getData()));

        channel.receiveData(10);
        channel.receiveData(20);

        Assertions.assertEquals(2, received.size());
        Assertions.assertEquals(10, received.get(0));
        Assertions.assertEquals(20, received.get(1));
        Assertions.assertEquals(1, SwitchHandler.activeCount("left"));
        Assertions.assertEquals(1, SwitchHandler.activeCount("right"));
        Assertions.assertTrue(routeEvents.isEmpty());
    }

    @Test
    public void routeSwitchShouldWaitUntilPreviousBranchPendingOutputFlushed() throws Throwable {
        List<Integer> downstream = new ArrayList<>();
        List<String> routeEvents = new ArrayList<>();
        ProtoConfig limitedConfig = new ProtoConfig();
        limitedConfig.setRcvSlotSize(1);

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("router", (ProtoRoutingDataSelector<Integer, Integer>) (ctx, rcvUp, rcvDown) -> {
            if (rcvUp.queueSize() == 0) {
                return null;
            }
            return "alpha";
        }, r -> {
            ProtoRoutingControl routingControl = r.control();
            r.branch("alpha", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("alpha", new SplitSwitchHandler("beta", routingControl, routeEvents)));
            r.branch("beta", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("beta", new BetaHandler(routeEvents)));
        }).nextDecoder("collector", limitedConfig, new CollectIntegerHandler(downstream)).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        channel.receiveData(1);

        Assertions.assertEquals(2, downstream.size());
        Assertions.assertEquals(Integer.valueOf(101), downstream.get(0));
        Assertions.assertEquals(Integer.valueOf(102), downstream.get(1));
        Assertions.assertTrue(routeEvents.isEmpty());

        channel.receiveData(2);

        Assertions.assertEquals(3, downstream.size());
        Assertions.assertEquals(Integer.valueOf(2002), downstream.get(2));
    }

    @Test
    public void nestedRouteSwitchShouldResumeWithinNearestRouterScope() throws Throwable {
        List<Integer> downstream = new ArrayList<>();
        List<String> innerRouteEvents = new ArrayList<>();
        List<String> outerRouteEvents = new ArrayList<>();
        ProtoConfig limitedConfig = new ProtoConfig();
        limitedConfig.setRcvSlotSize(1);

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("outer", (ProtoRoutingDataSelector<Integer, Integer>) (ctx, rcvUp, rcvDown) -> rcvUp.queueSize() == 0 ? null : "nested", outer -> {
            outer.branch("nested", branch -> branch.nextRouteAsStatic("inner", (ProtoRoutingDataSelector<Integer, Integer>) (ctx2, rcvUp2, rcvDown2) -> rcvUp2.queueSize() == 0 ? null : "alpha", inner -> {
                ProtoRoutingControl innerControl = inner.control();
                inner.branch("alpha", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("alpha", new SplitSwitchHandler("beta", innerControl, innerRouteEvents)));
                inner.branch("beta", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("beta", new BetaHandler(innerRouteEvents)));
            }).nextDecoder("outer-observer", new RouteEventObserver(outerRouteEvents)));
        }).nextDecoder("collector", limitedConfig, new CollectIntegerHandler(downstream)).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        channel.receiveData(1);

        Assertions.assertEquals(2, downstream.size());
        Assertions.assertEquals(Integer.valueOf(101), downstream.get(0));
        Assertions.assertEquals(Integer.valueOf(102), downstream.get(1));
        Assertions.assertTrue(innerRouteEvents.isEmpty());
        Assertions.assertTrue(outerRouteEvents.isEmpty());

        channel.receiveData(2);

        Assertions.assertEquals(3, downstream.size());
        Assertions.assertEquals(Integer.valueOf(2002), downstream.get(2));
        Assertions.assertTrue(outerRouteEvents.isEmpty());
    }

    @Test
    public void switchRouteWithNext_shouldFinishCurrentBranchThenApplyRouteChange() throws Throwable {
        RecordHandler.reset();
        List<String> stepLog = new ArrayList<>();

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("router", (ProtoRoutingDataSelector<Integer, Integer>) (ctx, rcvUp, rcvDown) -> rcvUp.queueSize() == 0 ? null : "alpha", r -> {
            ProtoRoutingControl routingControl = r.control();
            r.branch("alpha", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("alpha-switch", new SwitchStatusHandler(10, "beta", routingControl, ProtoStatus.Next, stepLog)).nextDecoder("alpha-tail", new LogHandler("alpha-tail", stepLog)));
            r.branch("beta", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("beta", new RecordHandler("beta")));
        }).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
        List<Object> received = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> received.add(data.getData()));

        channel.receiveData(10);
        channel.receiveData(20);

        Assertions.assertEquals(2, received.size());
        Assertions.assertEquals(10, received.get(0));
        Assertions.assertEquals(20, received.get(1));
        Assertions.assertEquals(2, stepLog.size());
        Assertions.assertEquals("alpha-switch", stepLog.get(0));
        Assertions.assertEquals("alpha-tail", stepLog.get(1));
        Assertions.assertEquals(1, RecordHandler.activeCount("beta"));
        Assertions.assertEquals(2, RecordHandler.messageCount("beta"));
    }

    @Test
    public void switchRouteWithStop_shouldStopCurrentBranchAndApplyRouteChangeInSameRound() throws Throwable {
        RecordHandler.reset();
        List<String> stepLog = new ArrayList<>();

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("router", (ProtoRoutingDataSelector<Integer, Integer>) (ctx, rcvUp, rcvDown) -> rcvUp.queueSize() == 0 ? null : "alpha", r -> {
            ProtoRoutingControl routingControl = r.control();
            r.branch("alpha", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("alpha-switch", new SwitchStatusHandler(10, "beta", routingControl, ProtoStatus.Stop, stepLog)).nextDecoder("alpha-tail", new LogHandler("alpha-tail", stepLog)));
            r.branch("beta", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("beta", new RecordHandler("beta")));
        }).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
        List<Object> received = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> received.add(data.getData()));

        channel.receiveData(10);

        Assertions.assertEquals(0, received.size());
        Assertions.assertEquals(1, stepLog.size());
        Assertions.assertEquals("alpha-switch", stepLog.get(0));
        Assertions.assertEquals(1, RecordHandler.activeCount("beta"));
        Assertions.assertEquals(1, RecordHandler.messageCount("beta"));

        channel.receiveData(20);

        Assertions.assertEquals(1, received.size());
        Assertions.assertEquals(20, received.get(0));
        Assertions.assertEquals(2, RecordHandler.messageCount("beta"));
    }

    @Test
    public void switchRouteWithAbort_shouldNotApplyUntilNextRouterEntry() throws Throwable {
        RecordHandler.reset();
        List<String> stepLog = new ArrayList<>();

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("router", (ProtoRoutingDataSelector<Integer, Integer>) (ctx, rcvUp, rcvDown) -> rcvUp.queueSize() == 0 ? null : "alpha", r -> {
            ProtoRoutingControl routingControl = r.control();
            r.branch("alpha", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("alpha-switch", new SwitchStatusHandler(10, "beta", routingControl, ProtoStatus.Abort, stepLog)));
            r.branch("beta", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("beta", new RecordHandler("beta")));
        }).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
        List<Object> received = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> received.add(data.getData()));

        channel.receiveData(10);

        Assertions.assertEquals(1, received.size());
        Assertions.assertEquals(10, received.get(0));
        Assertions.assertEquals(1, stepLog.size());
        Assertions.assertEquals("alpha-switch", stepLog.get(0));
        Assertions.assertEquals(0, RecordHandler.activeCount("beta"));
        Assertions.assertEquals(0, RecordHandler.messageCount("beta"));

        channel.receiveData(20);

        Assertions.assertEquals(2, received.size());
        Assertions.assertEquals(20, received.get(1));
        Assertions.assertEquals(1, RecordHandler.activeCount("beta"));
        Assertions.assertEquals(2, RecordHandler.messageCount("beta"));
    }

    @Test
    public void switchRouteMultipleTimes_shouldApplyOnlyLastRouteInSameEntry() throws Throwable {
        RecordHandler.reset();

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("router", (ProtoRoutingDataSelector<Integer, Integer>) (ctx, rcvUp, rcvDown) -> rcvUp.queueSize() == 0 ? null : "alpha", r -> {
            ProtoRoutingControl routingControl = r.control();
            r.branch("alpha", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("alpha", new MultiRouteSwitchHandler(routingControl, false, "beta", "gamma")));
            r.branch("beta", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("beta", new RecordHandler("beta")));
            r.branch("gamma", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("gamma", new RecordHandler("gamma")));
        }).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
        List<Object> received = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> received.add(data.getData()));

        channel.receiveData(10);

        Assertions.assertEquals(0, received.size());
        Assertions.assertEquals(0, RecordHandler.activeCount("beta"));
        Assertions.assertEquals(1, RecordHandler.activeCount("gamma"));
        Assertions.assertEquals(0, RecordHandler.messageCount("beta"));
        Assertions.assertEquals(1, RecordHandler.messageCount("gamma"));

        channel.receiveData(20);

        Assertions.assertEquals(1, received.size());
        Assertions.assertEquals(20, received.get(0));
        Assertions.assertEquals(0, RecordHandler.messageCount("beta"));
        Assertions.assertEquals(2, RecordHandler.messageCount("gamma"));
    }

    @Test
    public void switchRouteNextTickMultipleTimes_shouldApplyOnlyLastRouteOnNextEntry() throws Throwable {
        RecordHandler.reset();

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class).nextRouteAsStatic("router", (ProtoRoutingDataSelector<Integer, Integer>) (ctx, rcvUp, rcvDown) -> rcvUp.queueSize() == 0 ? null : "alpha", r -> {
            ProtoRoutingControl routingControl = r.control();
            r.branch("alpha", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("alpha", new MultiRouteSwitchHandler(routingControl, true, "beta", "gamma")));
            r.branch("beta", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("beta", new RecordHandler("beta")));
            r.branch("gamma", (ProtoBuilder<Integer, Integer> c) -> c.nextDecoder("gamma", new RecordHandler("gamma")));
        }).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());
        List<Object> received = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> received.add(data.getData()));

        channel.receiveData(10);

        Assertions.assertEquals(0, received.size());
        Assertions.assertEquals(0, RecordHandler.activeCount("beta"));
        Assertions.assertEquals(0, RecordHandler.activeCount("gamma"));
        Assertions.assertEquals(0, RecordHandler.messageCount("beta"));
        Assertions.assertEquals(0, RecordHandler.messageCount("gamma"));

        channel.receiveData(20);

        Assertions.assertEquals(1, received.size());
        Assertions.assertEquals(20, received.get(0));
        Assertions.assertEquals(0, RecordHandler.activeCount("beta"));
        Assertions.assertEquals(1, RecordHandler.activeCount("gamma"));
        Assertions.assertEquals(0, RecordHandler.messageCount("beta"));
        Assertions.assertEquals(1, RecordHandler.messageCount("gamma"));
    }
}
