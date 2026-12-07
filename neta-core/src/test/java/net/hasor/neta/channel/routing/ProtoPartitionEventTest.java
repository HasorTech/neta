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
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ProtoPartitionEventTest extends ProtoPartitionTestSupport {
    @Test
    public void directedEventsCommitRequestedCloseAfterReturningOrThrowing() throws Throwable {
        for (boolean fail : new boolean[] { false, true }) {
            ProtoPartitionControl[] control = new ProtoPartitionControl[1];
            int[] closed = { 0 };
            int[] delivered = { 0 };
            IllegalStateException expected = new IllegalStateException("directed-event-test");
            ManagedPartitionChannel managed = openChannel(91, ProtoHelper.typed(PartitionMessage.class, PartitionMessage.class).nextDuplex("dispatch", new EventEchoHandler() {
                @Override
                public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
                    if (event.getEventType() == Boolean.class) {
                        try {
                            Assertions.assertTrue(control[0].fireEvent(PartitionKey.newKey(1), SoEventObject.of(context.getChannel(), String.class, "close"), true));
                            Assertions.assertFalse(fail, "expected callback failure");
                        } catch (IllegalStateException error) {
                            Assertions.assertTrue(fail);
                            Assertions.assertSame(expected, error);
                        }
                        return false;
                    }
                    return true;
                }
            }).nextPartition("partition", new MessagePartitionSelector(), partition -> {
                control[0] = partition.control();
                partition.byInitializer(ctx -> ctx.addLastDecoder("consumer", new ProtoHandler<PartitionMessage, PartitionMessage>() {
                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getEventType() == String.class) {
                            PartitionKey key = PartitionKey.findKey(context);
                            Assertions.assertTrue(control[0].requestClose(key));
                            Assertions.assertTrue(control[0].contains(key), "closed inside its callback");
                            delivered[0]++;
                            if (fail) {
                                throw expected;
                            }
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<PartitionMessage> src, ProtoSndQueue<PartitionMessage> dst) {
                        while (src.hasMore())
                            src.skipMessage(1);
                        return ProtoStatus.Next;
                    }

                    @Override
                    public void onClose(ProtoContext context) {
                        closed[0]++;
                    }
                }));
            }).build());

            try {
                managed.getChannel().receiveData(new PartitionMessage(1, "A", true));
                managed.getChannel().fireEvent(Boolean.class, true);
                Assertions.assertEquals(1, delivered[0]);

                managed.getChannel().fireEvent(String.class, "owner-round");

                Assertions.assertEquals(1, closed[0]);
                Assertions.assertEquals(0, control[0].partitionSize());
            } finally {
                managed.close();
            }
        }
    }

    @Test
    public void directedEventsStayInsideExistingPartitionsAndHonorDirection() throws Throwable {
        for (boolean receive : new boolean[] { false, true }) {
            for (boolean consume : new boolean[] { false, true }) {
                ProtoPartitionControl[] control = new ProtoPartitionControl[1];
                List<String> delivered = new ArrayList<>();
                List<Boolean> results = new ArrayList<>();
                ManagedPartitionChannel managed = openChannel(90, ProtoHelper.typed(PartitionMessage.class, PartitionMessage.class).nextDuplex("dispatch", new ProtoDuplex<PartitionMessage, PartitionMessage, PartitionMessage, PartitionMessage>() {
                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
                        if (event.getEventType() == Boolean.class) {
                            SoEvent notice = SoEventObject.of(context.getChannel(), String.class, "notice");
                            results.add(control[0].fireEvent(PartitionKey.newKey(9), notice, receive));
                            results.add(control[0].fireEvent(PartitionKey.newKey(1), notice, receive));
                            return false;
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<PartitionMessage> up, ProtoSndQueue<PartitionMessage> down, ProtoRcvQueue<PartitionMessage> sendUp, ProtoSndQueue<PartitionMessage> sendDown) {
                        ProtoRcvQueue<PartitionMessage> src = isRcv ? up : sendUp;
                        ProtoSndQueue<PartitionMessage> dst = isRcv ? down : sendDown;

                        while (src.hasMore() && dst.hasSlot())
                            dst.offerMessage(src.takeMessage());

                        return ProtoStatus.Next;
                    }
                }).nextPartition("partition", new MessagePartitionSelector(), partition -> {
                    control[0] = partition.control();
                    partition.byInitializer(ctx -> {
                        for (String name : new String[] { "first", "last" }) {
                            ctx.addLast(name, new ProtoDuplex<PartitionMessage, PartitionMessage, PartitionMessage, PartitionMessage>() {
                                @Override
                                public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
                                    if (event.getEventType() == String.class) {
                                        delivered.add(PartitionKey.findKey(context).getKey() + ":" + name + ":" + isRcv);
                                        return !consume;
                                    }
                                    return true;
                                }

                                @Override
                                public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<PartitionMessage> up, ProtoSndQueue<PartitionMessage> down, ProtoRcvQueue<PartitionMessage> sendUp, ProtoSndQueue<PartitionMessage> sendDown) {
                                    ProtoRcvQueue<PartitionMessage> src = isRcv ? up : sendUp;
                                    while (src.hasMore())
                                        src.skipMessage(1);

                                    return ProtoStatus.Next;
                                }
                            });
                        }
                    });
                }).build());

                try {
                    managed.getChannel().receiveData(new PartitionMessage(1, "A", true), new PartitionMessage(2, "B", true));
                    managed.getChannel().fireEvent(Boolean.class, true);
                    Assertions.assertEquals(java.util.Arrays.asList(false, !consume), results);

                    List<String> expected = new ArrayList<>();
                    expected.add("1:" + (receive ? "first" : "last") + ":" + receive);
                    if (!consume) {
                        expected.add("1:" + (receive ? "last" : "first") + ":" + receive);
                    }

                    Assertions.assertEquals(expected, delivered);
                    Assertions.assertEquals(2, control[0].partitionSize());
                    Assertions.assertFalse(control[0].contains(PartitionKey.newKey(9)));
                } finally {
                    managed.close();
                }
            }
        }
    }

    @Test
    public void partitionPipelineShouldStopMatchedEventWhenBranchReturnsFalse() throws Throwable {
        ProtoPartitionDuplex<PartitionMessage, PartitionMessage> duplexer = new ProtoPartitionDuplex<>(new MessagePartitionSelector());
        duplexer.configDuplexer(null, ctx -> ctx.addLastDecoder("event-stop", new EventStopHandler()), null);

        ProtoContextCapture pipeline = new ProtoContextCapture();
        new NetManager().connectSync(new VrtSocketAddress(2), pipeline::capture, new VrtSoConfig());
        ProtoContext context = pipeline.context();
        ProtoQueue<PartitionMessage> rcvUp = new ProtoQueue<>(1);
        rcvUp.offerMessage(new PartitionMessage(1, "A", false));

        duplexer.onInit("partition", 1, 1, context);
        duplexer.onMessage(context, true, rcvUp, new ProtoQueue<PartitionMessage>(1), ProtoQueue.emptyRcv(), new ProtoQueue<PartitionMessage>(1));

        boolean result = duplexer.onEvent(context, SoEventObject.of(null, Integer.class, 1), true);
        Assertions.assertFalse(result);
    }

    @Test
    public void partitionPipelineShouldRouteEventsAndAllowEventDrivenClose() throws Throwable {
        final ProtoPartitionControl[] controlRef = new ProtoPartitionControl[1];
        ManagedPartitionChannel managed = openChannel(6, ProtoHelper.typed(PartitionMessage.class, PartitionMessage.class).nextPartition("partition", new MessagePartitionSelector(), partition -> {
            controlRef[0] = partition.control();
            partition.byInitializer(ctx -> ctx.addLastDecoder("collector", new EventClosingCollectHandler(controlRef)));
        }).nextEncoder("pass-through", new PassThroughEncoder()).build());

        try {
            List<PartitionMessage> outbound = subscribeOutbound(managed.getChannel());

            managed.getChannel().receiveData(new PartitionMessage(1, "A", false));
            managed.getChannel().fireEvent(Integer.class, 1);
            managed.getChannel().receiveData(new PartitionMessage(1, "B", true));

            Assertions.assertEquals(1, outbound.size());
            Assertions.assertEquals(1, outbound.get(0).getPartitionId());
            Assertions.assertEquals("B", outbound.get(0).getBody());
        } finally {
            managed.close();
        }
    }

    @Test
    public void partitionPipelineShouldIgnoreNewPartitionEventWhileCreationFrozen() throws Throwable {
        final ProtoPartitionControl[] controlRef = new ProtoPartitionControl[1];
        ManagedPartitionChannel managed = openChannel(9, ProtoHelper.typed(PartitionMessage.class, PartitionMessage.class).nextPartition("partition", new MessagePartitionSelector(), partition -> {
            controlRef[0] = partition.control();
            partition.byInitializer(ctx -> ctx.addLastDecoder("collector", new CollectingHandler()));
        }).nextEncoder("pass-through", new PassThroughEncoder()).build());

        try {
            controlRef[0].lockCreation();
            managed.getChannel().fireEvent(Integer.class, 3);
            Assertions.assertEquals(0, controlRef[0].partitionSize());
        } finally {
            managed.close();
        }
    }

    @Test
    public void partitionPipelineShouldNotPassMatchedEventThroughWhenPartitionCreationFails() throws Throwable {
        final ProtoPartitionControl[] controlRef = new ProtoPartitionControl[1];
        List<Integer> eventTrace = new ArrayList<>();
        ProtoInitializer initializer = ProtoHelper.typed(PartitionMessage.class, PartitionMessage.class).nextPartition("partition", new MessagePartitionSelector(), partition -> {
            controlRef[0] = partition.control();
            partition.byInitializer(ctx -> ctx.addLastDecoder("collector", new CollectingHandler()));
        }).nextDecoder("event-record", new EventRecordHandler(eventTrace)).build();

        ManagedPartitionChannel managed = openChannel(16, initializer);

        try {
            controlRef[0].lockCreation();
            managed.getChannel().fireEvent(Integer.class, 3);

            Assertions.assertTrue(eventTrace.isEmpty());
            Assertions.assertEquals(0, controlRef[0].partitionSize());
        } finally {
            managed.close();
        }
    }
}
