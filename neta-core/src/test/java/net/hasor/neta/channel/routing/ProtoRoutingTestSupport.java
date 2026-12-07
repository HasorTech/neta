/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.routing;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Assertions;

abstract class ProtoRoutingTestSupport {
    record RecordHandler(String name) implements ProtoHandler<Integer, Integer> {

        private static final Map<String, Integer> ACTIVE_COUNTS  = new HashMap<>();
            private static final Map<String, Integer> MESSAGE_COUNTS = new HashMap<>();

            static int activeCount(String name) {
                return ACTIVE_COUNTS.getOrDefault(name, 0);
            }

            static int messageCount(String name) {
                return MESSAGE_COUNTS.getOrDefault(name, 0);
            }

            static void reset() {
                ACTIVE_COUNTS.clear();
                MESSAGE_COUNTS.clear();
            }

            @Override
            public void onActive(ProtoContext context) {
                ACTIVE_COUNTS.put(this.name, ACTIVE_COUNTS.getOrDefault(this.name, 0) + 1);
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                MESSAGE_COUNTS.put(this.name, MESSAGE_COUNTS.getOrDefault(this.name, 0) + 1);
                dst.offerMessage(src.takeMessage(src.queueSize()));
                return ProtoStatus.Next;
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof RecordHandler other && Objects.equals(this.name, other.name);
            }

        @Override
            public String toString() {
                return "RecordHandler[name=" + this.name + "]";
            }
        }

    record SwitchHandler(String name, int triggerValue, String targetRoute, ProtoRoutingControl routingControl, List<String> routeEvents) implements ProtoHandler<Integer, Integer> {

        private static final Map<String, Integer> ACTIVE_COUNTS = new HashMap<>();

            static int activeCount(String name) {
                return ACTIVE_COUNTS.getOrDefault(name, 0);
            }

            static void reset() {
                ACTIVE_COUNTS.clear();
            }

            @Override
            public void onActive(ProtoContext context) {
                ACTIVE_COUNTS.put(this.name, ACTIVE_COUNTS.getOrDefault(this.name, 0) + 1);
            }

            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getEventType() == ProtoRouteEvent.class) {
                    ProtoRouteEvent changedEvent = (ProtoRouteEvent) event.getData();
                    this.routeEvents.add(changedEvent.fromRoute() + "->" + changedEvent.toRoute());
                }
                return true;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                Integer value = src.takeMessage();
                if (value != null) {
                    dst.offerMessage(value);
                }
                if (value != null && value == this.triggerValue) {
                    Assertions.assertNotNull(this.routingControl);

                    this.routingControl.switchRoute(this.targetRoute);
                }
                return ProtoStatus.Next;
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof SwitchHandler other && Objects.equals(this.name, other.name) && this.triggerValue == other.triggerValue && Objects.equals(this.targetRoute, other.targetRoute) && Objects.equals(this.routingControl, other.routingControl) && Objects.equals(this.routeEvents, other.routeEvents);
            }

            @Override
            public int hashCode() {
                int hash = Objects.hashCode(this.name);
                hash = 31 * hash + Integer.hashCode(this.triggerValue);
                hash = 31 * hash + Objects.hashCode(this.targetRoute);
                hash = 31 * hash + Objects.hashCode(this.routingControl);
                hash = 31 * hash + Objects.hashCode(this.routeEvents);
                return hash;
            }

            @Override
            public String toString() {
                return "SwitchHandler[name=" + this.name + ", triggerValue=" + this.triggerValue + ", targetRoute=" + this.targetRoute + ", routingControl=" + this.routingControl + ", routeEvents=" + this.routeEvents + "]";
            }
        }

    record SplitSwitchHandler(String targetRoute, ProtoRoutingControl routingControl, List<String> routeEvents) implements ProtoHandler<Integer, Integer> {

        @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getEventType() == ProtoRouteEvent.class) {
                    ProtoRouteEvent changedEvent = (ProtoRouteEvent) event.getData();
                    this.routeEvents.add(changedEvent.fromRoute() + "->" + changedEvent.toRoute());
                }
                return true;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                Integer value = src.takeMessage();
                if (value == null) {
                    return ProtoStatus.Next;
                }

                dst.offerMessage(value + 100);
                dst.offerMessage(value + 101);
                Assertions.assertNotNull(this.routingControl);

                this.routingControl.switchRoute(this.targetRoute);
                return ProtoStatus.Next;
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof SplitSwitchHandler other && Objects.equals(this.targetRoute, other.targetRoute) && Objects.equals(this.routingControl, other.routingControl) && Objects.equals(this.routeEvents, other.routeEvents);
            }

        @Override
            public String toString() {
                return "SplitSwitchHandler[targetRoute=" + this.targetRoute + ", routingControl=" + this.routingControl + ", routeEvents=" + this.routeEvents + "]";
            }
        }

    record BetaHandler(List<String> routeEvents) implements ProtoHandler<Integer, Integer> {

        @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getEventType() == ProtoRouteEvent.class) {
                    ProtoRouteEvent changedEvent = (ProtoRouteEvent) event.getData();
                    this.routeEvents.add(changedEvent.fromRoute() + "->" + changedEvent.toRoute());
                }
                return true;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                Integer value = src.takeMessage();
                if (value != null) {
                    dst.offerMessage(value + 2000);
                }
                return ProtoStatus.Next;
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof BetaHandler other && Objects.equals(this.routeEvents, other.routeEvents);
            }

        @Override
            public String toString() {
                return "BetaHandler[routeEvents=" + this.routeEvents + "]";
            }
        }

    record CollectIntegerHandler(List<Integer> downstream) implements ProtoHandler<Integer, Integer> {

        @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                while (src.hasMore()) {
                    this.downstream.add(src.takeMessage());
                }
                return ProtoStatus.Next;
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof CollectIntegerHandler other && Objects.equals(this.downstream, other.downstream);
            }

        @Override
            public String toString() {
                return "CollectIntegerHandler[downstream=" + this.downstream + "]";
            }
        }

    record RouteEventObserver(List<String> routeEvents) implements ProtoHandler<Integer, Integer> {

        @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getEventType() == ProtoRouteEvent.class) {
                    ProtoRouteEvent changedEvent = (ProtoRouteEvent) event.getData();
                    this.routeEvents.add(changedEvent.fromRoute() + "->" + changedEvent.toRoute());
                }
                return true;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                dst.offerMessage(src.takeMessage(src.queueSize()));
                return ProtoStatus.Next;
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof RouteEventObserver other && Objects.equals(this.routeEvents, other.routeEvents);
            }

        @Override
            public String toString() {
                return "RouteEventObserver[routeEvents=" + this.routeEvents + "]";
            }
        }

    record SwitchStatusHandler(int triggerValue, String targetRoute, ProtoRoutingControl routingControl, ProtoStatus returnStatus, List<String> stepLog) implements ProtoHandler<Integer, Integer> {

        @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                Integer value = src.takeMessage();
                if (value != null) {
                    this.stepLog.add("alpha-switch");
                    dst.offerMessage(value);
                    if (value == this.triggerValue) {
                        Assertions.assertNotNull(this.routingControl);

                        this.routingControl.switchRoute(this.targetRoute);
                        return this.returnStatus;
                    }
                }
                return ProtoStatus.Next;
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof SwitchStatusHandler other && this.triggerValue == other.triggerValue && Objects.equals(this.targetRoute, other.targetRoute) && Objects.equals(this.routingControl, other.routingControl) && Objects.equals(this.returnStatus, other.returnStatus) && Objects.equals(this.stepLog, other.stepLog);
            }

            @Override
            public int hashCode() {
                int hash = Integer.hashCode(this.triggerValue);
                hash = 31 * hash + Objects.hashCode(this.targetRoute);
                hash = 31 * hash + Objects.hashCode(this.routingControl);
                hash = 31 * hash + Objects.hashCode(this.returnStatus);
                hash = 31 * hash + Objects.hashCode(this.stepLog);
                return hash;
            }

            @Override
            public String toString() {
                return "SwitchStatusHandler[triggerValue=" + this.triggerValue + ", targetRoute=" + this.targetRoute + ", routingControl=" + this.routingControl + ", returnStatus=" + this.returnStatus + ", stepLog=" + this.stepLog + "]";
            }
        }

    record SeedSwitchHandler(ProtoRoutingControl routingControl, String targetRoute, boolean nextTick, List<String> stepLog) implements ProtoHandler<Integer, Integer> {

        SeedSwitchHandler(ProtoRoutingControl routingControl, String targetRoute, List<String> stepLog) {
                this(routingControl, targetRoute, false, stepLog);
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                Integer value = src.takeMessage();
                if (value != null) {
                    this.stepLog.add("alpha-switch");
                    if (this.nextTick) {
                        this.routingControl.switchRouteNextTick(this.targetRoute, value + 1000);
                    } else {
                        this.routingControl.switchRoute(this.targetRoute, value + 1000);
                    }
                    return ProtoStatus.Stop;
                }

                return ProtoStatus.Next;
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof SeedSwitchHandler other && Objects.equals(this.routingControl, other.routingControl) && Objects.equals(this.targetRoute, other.targetRoute) && this.nextTick == other.nextTick && Objects.equals(this.stepLog, other.stepLog);
            }

            @Override
            public int hashCode() {
                int hash = Objects.hashCode(this.routingControl);
                hash = 31 * hash + Objects.hashCode(this.targetRoute);
                hash = 31 * hash + Boolean.hashCode(this.nextTick);
                hash = 31 * hash + Objects.hashCode(this.stepLog);
                return hash;
            }

            @Override
            public String toString() {
                return "SeedSwitchHandler[routingControl=" + this.routingControl + ", targetRoute=" + this.targetRoute + ", nextTick=" + this.nextTick + ", stepLog=" + this.stepLog + "]";
            }
        }

    record SeedAwareHandler(ProtoRoutingControl routingControl, List<String> stepLog, String prefix) implements ProtoHandler<Integer, Integer> {

        SeedAwareHandler(ProtoRoutingControl routingControl, List<String> stepLog) {
                this(routingControl, stepLog, "beta");
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                this.stepLog.add(this.prefix + "-hasSeed=" + this.routingControl.hasSeed());
                this.stepLog.add(this.prefix + "-seed=" + this.routingControl.takeSeed());
                Integer value = src.takeMessage();
                if (value != null) {
                    dst.offerMessage(value);
                }
                return ProtoStatus.Next;
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof SeedAwareHandler other && Objects.equals(this.routingControl, other.routingControl) && Objects.equals(this.stepLog, other.stepLog) && Objects.equals(this.prefix, other.prefix);
            }

        @Override
            public String toString() {
                return "SeedAwareHandler[routingControl=" + this.routingControl + ", stepLog=" + this.stepLog + ", prefix=" + this.prefix + "]";
            }
        }

    record MultiRouteSwitchHandler(ProtoRoutingControl routingControl, boolean nextTick, String firstRoute, String secondRoute) implements ProtoHandler<Integer, Integer> {

        @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                Integer value = src.takeMessage();
                if (value != null) {
                    if (this.nextTick) {
                        this.routingControl.switchRouteNextTick(this.firstRoute);
                        this.routingControl.switchRouteNextTick(this.secondRoute);
                    } else {
                        this.routingControl.switchRoute(this.firstRoute);
                        this.routingControl.switchRoute(this.secondRoute);
                    }
                    return ProtoStatus.Stop;
                }

                return ProtoStatus.Next;
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof MultiRouteSwitchHandler other && Objects.equals(this.routingControl, other.routingControl) && this.nextTick == other.nextTick && Objects.equals(this.firstRoute, other.firstRoute) && Objects.equals(this.secondRoute, other.secondRoute);
            }

            @Override
            public int hashCode() {
                int hash = Objects.hashCode(this.routingControl);
                hash = 31 * hash + Boolean.hashCode(this.nextTick);
                hash = 31 * hash + Objects.hashCode(this.firstRoute);
                hash = 31 * hash + Objects.hashCode(this.secondRoute);
                return hash;
            }

            @Override
            public String toString() {
                return "MultiRouteSwitchHandler[routingControl=" + this.routingControl + ", nextTick=" + this.nextTick + ", firstRoute=" + this.firstRoute + ", secondRoute=" + this.secondRoute + "]";
            }
        }

    static ProtoHandler<Integer, Integer> onNextValue(Runnable switchRoutes) {
        return (context, src, dst) -> {
            if (src.takeMessage() == null) {
                return ProtoStatus.Next;
            }

            switchRoutes.run();
            return ProtoStatus.Stop;
        };
    }

    record ByteBufSeedObserveHandler(ProtoRoutingControl routingControl, List<String> stepLog) implements ProtoHandler<Integer, Integer> {

        @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                Object seed = this.routingControl.takeSeed();
                this.stepLog.add("gamma-seedRefCnt=" + ((ByteBuf) seed).refCnt());
                Integer value = src.takeMessage();
                if (value != null) {
                    dst.offerMessage(value);
                }
                ((ByteBuf) seed).release();
                return ProtoStatus.Next;
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof ByteBufSeedObserveHandler other && Objects.equals(this.routingControl, other.routingControl) && Objects.equals(this.stepLog, other.stepLog);
            }

        @Override
            public String toString() {
                return "ByteBufSeedObserveHandler[routingControl=" + this.routingControl + ", stepLog=" + this.stepLog + "]";
            }
        }

    record SeedRemoveHandler(ProtoRoutingControl routingControl, List<String> stepLog) implements ProtoHandler<Integer, Integer> {

        @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                src.takeMessage();
                this.stepLog.add("beta-beforeRemove=" + this.routingControl.hasSeed());
                this.routingControl.removeSeed();
                this.stepLog.add("beta-afterRemove=" + this.routingControl.hasSeed());
                return ProtoStatus.Next;
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof SeedRemoveHandler other && Objects.equals(this.routingControl, other.routingControl) && Objects.equals(this.stepLog, other.stepLog);
            }

        @Override
            public String toString() {
                return "SeedRemoveHandler[routingControl=" + this.routingControl + ", stepLog=" + this.stepLog + "]";
            }
        }

    record LogHandler(String name, List<String> stepLog) implements ProtoHandler<Integer, Integer> {

        @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                this.stepLog.add(this.name);
                dst.offerMessage(src.takeMessage(src.queueSize()));
                return ProtoStatus.Next;
            }

            @Override
            public boolean equals(Object obj) {
                return obj instanceof LogHandler other && Objects.equals(this.name, other.name) && Objects.equals(this.stepLog, other.stepLog);
            }

        @Override
            public String toString() {
                return "LogHandler[name=" + this.name + ", stepLog=" + this.stepLog + "]";
            }
        }
}
