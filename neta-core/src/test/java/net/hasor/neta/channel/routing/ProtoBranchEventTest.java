/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.routing;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "inbound={0}, partition={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class ProtoBranchEventTest {
    private final boolean inbound;
    private final boolean partition;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { true, false }, new Object[] { false, false }, new Object[] { true, true }, new Object[] { false, true });
    }

    public ProtoBranchEventTest(boolean inbound, boolean partition) {
        this.inbound = inbound;
        this.partition = partition;
    }

    @Test
    public void middleOfBranchContinuesThroughLocalAndParentHandlers() throws Exception {
        verify(true, true, null, List.of("local", "parent", "root"));
    }

    @Test
    public void localConsumptionStopsAtTheCurrentBranch() throws Exception {
        verify(true, true, "local", List.of("local"));
    }

    @Test
    public void parentConsumptionStopsBeforeTheGrandparent() throws Exception {
        verify(true, true, "parent", List.of("local", "parent"));
    }

    @Test
    public void boundaryEventHonorsParentConsumption() throws Exception {
        verify(false, true, "parent", List.of("parent"));
    }

    @Test
    public void boundaryEventCrossesBothParents() throws Exception {
        verify(false, true, null, List.of("parent", "root"));
    }

    @Test
    public void missingParentSegmentContinuesToTheGrandparent() throws Exception {
        verify(true, false, null, List.of("local", "root"));
    }

    private void verify(boolean localHandlers, boolean parentHandlers, String consumer, List<String> expected) throws Exception {
        List<String> events = new ArrayList<>();
        List<Throwable> failures = new ArrayList<>();
        ProtoInitializer leaf = init -> {
            if (localHandlers) {
                init.addLast("local-before", observer("local", false, consumer, events));
            }
            init.addLastDecoder("source", (ProtoHandler<Integer, Integer>) (context, src, dst) -> {
                while (src.hasMore()) {
                    src.takeMessage();
                    if (this.inbound) {
                        context.fireEventRcv(Signal.class, new Signal());
                    } else {
                        context.fireEventSnd(Signal.class, new Signal());
                    }
                }
                return ProtoStatus.Next;
            });
            if (localHandlers) {
                init.addLast("local-after", observer("local", true, consumer, events));
            }
        };
        ProtoInitializer parent = init -> {
            if (parentHandlers) {
                init.addLast("parent-before", observer("parent", false, consumer, events));
            }
            if (this.partition) {
                init.<Integer, Integer>nextPartition("inner", (context, kind, data) -> PartitionKey.newKey("one"), builder -> builder.byInitializer(leaf));
            } else {
                init.<Integer, Integer>nextRouteAsStatic("inner", "leaf", routes -> routes.branchByInitializer("leaf", leaf));
            }
            if (parentHandlers) {
                init.addLast("parent-after", observer("parent", true, consumer, events));
            }
        };
        NetManager manager = new NetManager();

        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), init -> {
                init.addLast("root-before", observer("root", false, consumer, events));
                init.<Integer, Integer>nextRouteAsStatic("outer", "parent", routes -> routes.branchByInitializer("parent", parent));
                init.addLast("root-after", observer("root", true, consumer, events));
            }, VrtSoConfig.asServer());
            channel.subscribe(p -> p.getError() != null, p -> failures.add(p.getError()));
            List<Signal> subscribed = new ArrayList<>();
            manager.subscribeEvent(payload -> payload.getEvent().getEventType() == Signal.class, payload -> {
                assertEquals(channel, payload.getSource());
                subscribed.add((Signal) payload.getEvent().getData());
            });
            channel.receiveData(1);
            channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();

            assertTrue(failures.isEmpty(), failures.toString());
            assertEquals(expected, events);
            assertEquals(consumer == null ? 1 : 0, subscribed.size());
        } finally {
            manager.shutdown();
        }
    }

    private ProtoDuplex<Integer, Integer, Integer, Integer> observer(String name, boolean after, String consumer, List<String> events) {
        return new ProtoDuplex<Integer, Integer, Integer, Integer>() {
            @Override
            public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
                if (event.getData() instanceof Signal) {
                    assertEquals(inbound, isRcv);
                    assertEquals(inbound, after, "event crossed the wrong side of the branch");
                    events.add(name);
                    return !StringUtils.equals(name, consumer);
                }
                return true;
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<Integer> rcvUp, ProtoSndQueue<Integer> rcvDown, ProtoRcvQueue<Integer> sndUp, ProtoSndQueue<Integer> sndDown) {
                ProtoRcvQueue<Integer> src = isRcv ? rcvUp : sndUp;
                ProtoSndQueue<Integer> dst = isRcv ? rcvDown : sndDown;

                while (src.hasMore() && dst.hasSlot()) {
                    dst.offerMessage(src.takeMessage());
                }

                return ProtoStatus.Next;
            }
        };
    }

    private static final class Signal {
    }
}
