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

public class ProtoPartitionUnmatchedTest extends ProtoPartitionTestSupport {
    @Test
    public void unmatchedMessagesWaitForTheSingleSlotAfterPartitionOutput() throws Throwable {
        for (var selector : List.of(new MessagePartitionSelector(), new DefaultAwareMessagePartitionSelector())) {
            List<String> downstream = new ArrayList<>();
            ProtoConfig singleSlot = new ProtoConfig();
            singleSlot.setRcvSlotSize(1);
            ProtoInitializer initializer = pipe -> pipe//
                    .<PartitionMessage, PartitionMessage>nextPartition("partition", selector, parts -> parts.byInitializer(ctx -> ctx.addLast("pass", new EventEchoHandler()))) //
                    .nextDecoder("consumer", singleSlot, new DownstreamCollectHandler(downstream));

            ManagedPartitionChannel managed = openChannel(22, initializer);
            try {
                // A fills the only slot. B must wait on the parent, whether unmatched or sent to an unconfigured default.
                managed.getChannel().receiveData(new PartitionMessage(1, "A", true), new PartitionMessage(0, "B", true), new PartitionMessage(1, "C", true));
                Assertions.assertEquals(List.of("A", "B", "C"), downstream);
            } finally {
                managed.close();
            }
        }
    }

    @Test
    public void partitionPipelineShouldIgnoreUnmatchedMessagesAndOnlyCallPolicyOnFirstCreation() throws Throwable {
        final int[] policyCalls = { 0 };
        final int[] branchCalls = { 0 };
        ManagedPartitionChannel managed = openChannel(3, pipe -> pipe.<PartitionMessage, PartitionMessage>nextPartition("partition", new MessagePartitionSelector(), partition -> {
            partition.policy((context, control, triggerKind, partitionKey, trigger) -> {
                policyCalls[0]++;
                return ProtoPartitionPolicy.ReceivePolicy.Accept;
            });
            partition.byInitializer(ctx -> ctx.addLastDecoder("counter", new CountingHandler(branchCalls)));
        }));

        try {
            managed.getChannel().receiveData(new PartitionMessage(0, "IGNORED", false));
            managed.getChannel().receiveData(new PartitionMessage(1, "A", false), new PartitionMessage(1, "B", false), new PartitionMessage(1, "C", false));
            managed.getChannel().receiveData(new PartitionMessage(0, "IGNORED", true));
            managed.getChannel().receiveData(new PartitionMessage(1, "D", false));

            Assertions.assertEquals(1, policyCalls[0]);
            Assertions.assertEquals(2, branchCalls[0]);
        } finally {
            managed.close();
        }
    }

    @Test
    public void partitionPipelineShouldRouteUnmatchedMessagesIntoDefaultPartition() throws Throwable {
        final ProtoPartitionControl[] controlRef = new ProtoPartitionControl[1];
        ManagedPartitionChannel managed = openChannel(10, pipe -> pipe.<PartitionMessage, PartitionMessage>nextPartition("partition", new DefaultAwareMessagePartitionSelector(), partition -> {
            controlRef[0] = partition.control();
            partition.byInitializer(ctx -> ctx.addLastDecoder("collector", new CollectingHandler()));
            partition.byDefault(ctx -> ctx.addLastDecoder("default-collector", new CollectingHandler()));
        }).nextEncoder("pass-through", new PassThroughEncoder()));

        try {
            List<PartitionMessage> outbound = subscribeOutbound(managed.getChannel());

            managed.getChannel().receiveData(new PartitionMessage(0, "DEFAULT", true));
            managed.getChannel().receiveData(new PartitionMessage(1, "MATCHED", true));

            managed.getChannel().whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            Assertions.assertEquals(2, outbound.size());
            Assertions.assertNotNull(controlRef[0]);
            Assertions.assertTrue(controlRef[0].contains(PartitionKey.defaultKey()));
            Assertions.assertEquals(0, outbound.get(0).getPartitionId());
            Assertions.assertEquals("DEFAULT", outbound.get(0).getBody());
            Assertions.assertEquals(1, outbound.get(1).getPartitionId());
            Assertions.assertEquals("MATCHED", outbound.get(1).getBody());
        } finally {
            managed.close();
        }
    }

    @Test
    public void partitionPipelineShouldRouteUnmatchedEventsIntoDefaultPartition() throws Throwable {
        ManagedPartitionChannel managed = openChannel(11, pipe -> pipe.<PartitionMessage, PartitionMessage>nextPartition("partition", new DefaultAwareMessagePartitionSelector(), partition -> {
            partition.byInitializer(ctx -> ctx.addLast("event-echo", new EventEchoHandler()));
            partition.byDefault(ctx -> ctx.addLast("default-event", new EventEchoHandler()));
        }).nextEncoder("pass-through", new PassThroughEncoder()));

        try {
            List<PartitionMessage> outbound = subscribeOutbound(managed.getChannel());

            managed.getChannel().fireEvent(Integer.class, 0);
            managed.getChannel().fireEvent(Integer.class, 2);

            managed.getChannel().whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            Assertions.assertEquals(2, outbound.size());
            Assertions.assertEquals(0, outbound.get(0).getPartitionId());
            Assertions.assertEquals("EVENT-0", outbound.get(0).getBody());
            Assertions.assertEquals(2, outbound.get(1).getPartitionId());
            Assertions.assertEquals("EVENT-2", outbound.get(1).getBody());
        } finally {
            managed.close();
        }
    }

    @Test
    public void partitionPipelineShouldPassThroughUnmatchedEventWhenDefaultPartitionIsAbsent() throws Throwable {
        ProtoPartitionDuplex<PartitionMessage, PartitionMessage> duplexer = new ProtoPartitionDuplex<>(new MessagePartitionSelector());
        duplexer.configDuplexer(null, ctx -> ctx.addLastDecoder("collector", new CollectingHandler()), null);

        ProtoContextCapture pipeline = new ProtoContextCapture();
        new NetManager().connectSync(new VrtSocketAddress(12), pipeline::capture, new VrtSoConfig());
        ProtoContext context = pipeline.context();

        duplexer.onInit("partition", 1, 1, context);
        boolean result = duplexer.onEvent(context, SoEventObject.of(null, Integer.class, 0), true);
        Assertions.assertTrue(result);
    }

    @Test
    public void partitionPipelineShouldPassThroughUnmatchedMessagesWhenDefaultPartitionIsAbsent() throws Throwable {
        List<String> downstream = new ArrayList<>();
        ProtoConfig limitedConfig = new ProtoConfig();
        limitedConfig.setRcvSlotSize(4);

        ProtoInitializer initializer = pipe -> pipe.<PartitionMessage, PartitionMessage>nextPartition("partition", new MessagePartitionSelector(), partition -> {
            partition.byInitializer(ctx -> ctx.nextDecoder("collector", new CollectingHandler()));
        }).nextDecoder("downstream", limitedConfig, new DownstreamCollectHandler(downstream));

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(13), initializer, new VrtSoConfig());
        channel.receiveData(new PartitionMessage(0, "P", false), new PartitionMessage(0, "T", true));

        Assertions.assertEquals(2, downstream.size());
        Assertions.assertEquals("P", downstream.get(0));
        Assertions.assertEquals("T", downstream.get(1));
    }

    @Test
    public void partitionPipelineShouldPassThroughUnmatchedMessagesWhenDefaultPartitionInitializerIsEmpty() throws Throwable {
        final ProtoPartitionControl[] controlRef = new ProtoPartitionControl[1];
        List<String> downstream = new ArrayList<>();
        ProtoConfig limitedConfig = new ProtoConfig();
        limitedConfig.setRcvSlotSize(4);

        ProtoInitializer initializer = pipe -> pipe.<PartitionMessage, PartitionMessage>nextPartition("partition", new DefaultAwareMessagePartitionSelector(), partition -> {
            controlRef[0] = partition.control();
            partition.byInitializer(ctx -> ctx.addLastDecoder("collector", new CollectingHandler()));
            partition.byDefault(ctx -> {
            });
        }).nextDecoder("downstream", limitedConfig, new DownstreamCollectHandler(downstream));

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(14), initializer, new VrtSoConfig());
        channel.receiveData(new PartitionMessage(0, "P", false), new PartitionMessage(0, "T", true));

        Assertions.assertEquals(2, downstream.size());
        Assertions.assertEquals("P", downstream.get(0));
        Assertions.assertEquals("T", downstream.get(1));
        Assertions.assertNotNull(controlRef[0]);
        Assertions.assertFalse(controlRef[0].contains(PartitionKey.defaultKey()));
    }

    @Test
    public void partitionPipelineShouldPassThroughUnmatchedEventsWhenDefaultPartitionInitializerIsEmpty() throws Throwable {
        final ProtoPartitionControl[] controlRef = new ProtoPartitionControl[1];
        List<Integer> eventTrace = new ArrayList<>();
        ProtoInitializer initializer = pipe -> pipe.<PartitionMessage, PartitionMessage>nextPartition("partition", new DefaultAwareMessagePartitionSelector(), partition -> {
            controlRef[0] = partition.control();
            partition.byInitializer(ctx -> ctx.addLastDecoder("collector", new CollectingHandler()));
            partition.byDefault(ctx -> {
            });
        }).nextDecoder("event-record", new EventRecordHandler(eventTrace));

        ManagedPartitionChannel managed = openChannel(15, initializer);

        try {
            managed.getChannel().fireEvent(Integer.class, 0);

            Assertions.assertEquals(1, eventTrace.size());
            Assertions.assertEquals(Integer.valueOf(0), eventTrace.get(0));
            Assertions.assertNotNull(controlRef[0]);
            Assertions.assertFalse(controlRef[0].contains(PartitionKey.defaultKey()));
        } finally {
            managed.close();
        }
    }

    @Test
    public void partitionPipelineShouldEmitUnmatchedMessagesEventWhenNewPartitionIsLocked() throws Throwable {
        final ProtoPartitionControl[] controlRef = new ProtoPartitionControl[1];
        final List<UnmatchedEventSnapshot> droppedTrace = new ArrayList<>();
        ProtoInitializer initializer = pipe -> pipe.<PartitionMessage, PartitionMessage>nextPartition("partition", new MessagePartitionSelector(), partition -> {
            controlRef[0] = partition.control();
            partition.byInitializer(ctx -> ctx.addLastDecoder("collector", new CollectingHandler()));
        }).nextDecoder("unmatched-record", new UnmatchedMessagesRecordHandler(droppedTrace));

        ManagedPartitionChannel managed = openChannel(17, initializer);

        try {
            managed.getChannel().receiveData(new PartitionMessage(1, "A", false));
            controlRef[0].lockCreation();
            managed.getChannel().receiveData(new PartitionMessage(2, "DROP-1", false), new PartitionMessage(2, "DROP-2", true));

            Assertions.assertEquals(1, droppedTrace.size());
            Assertions.assertEquals(PartitionKey.newKey(2), droppedTrace.get(0).getPartitionKey());
            Assertions.assertEquals(2, droppedTrace.get(0).getMessages().size());
            Assertions.assertEquals("DROP-1", droppedTrace.get(0).getMessages().get(0).getBody());
            Assertions.assertEquals("DROP-2", droppedTrace.get(0).getMessages().get(1).getBody());
            Assertions.assertFalse(controlRef[0].contains(PartitionKey.newKey(2)));
        } finally {
            managed.close();
        }
    }

    @Test
    public void partitionPipelineShouldEmitUnmatchedMessagesEventWhenDefaultPartitionIsLocked() throws Throwable {
        final ProtoPartitionControl[] controlRef = new ProtoPartitionControl[1];
        final List<UnmatchedEventSnapshot> droppedTrace = new ArrayList<>();
        ProtoInitializer initializer = pipe -> pipe.<PartitionMessage, PartitionMessage>nextPartition("partition", new DefaultAwareMessagePartitionSelector(), partition -> {
            controlRef[0] = partition.control();
            partition.byInitializer(ctx -> ctx.addLastDecoder("collector", new CollectingHandler()));
            partition.byDefault(ctx -> ctx.addLastDecoder("default-collector", new CollectingHandler()));
        }).nextDecoder("unmatched-record", new UnmatchedMessagesRecordHandler(droppedTrace));

        ManagedPartitionChannel managed = openChannel(18, initializer);

        try {
            controlRef[0].lockCreation();
            managed.getChannel().receiveData(new PartitionMessage(0, "DEFAULT-1", false), new PartitionMessage(0, "DEFAULT-2", true));

            Assertions.assertEquals(1, droppedTrace.size());
            Assertions.assertEquals(PartitionKey.defaultKey(), droppedTrace.get(0).getPartitionKey());
            Assertions.assertEquals(2, droppedTrace.get(0).getMessages().size());
            Assertions.assertEquals("DEFAULT-1", droppedTrace.get(0).getMessages().get(0).getBody());
            Assertions.assertEquals("DEFAULT-2", droppedTrace.get(0).getMessages().get(1).getBody());
            Assertions.assertFalse(controlRef[0].contains(PartitionKey.defaultKey()));
        } finally {
            managed.close();
        }
    }

    @Test
    public void partitionPipelineShouldReleaseByteBufAfterUnmatchedEventCallbackReturns() throws Throwable {
        final ProtoPartitionControl[] controlRef = new ProtoPartitionControl[1];
        final List<ByteBuf> observedBuffers = new ArrayList<>();
        ProtoInitializer initializer = pipe -> pipe.<ByteBuf, ByteBuf>nextPartition("partition", new ProtoPartitionSelector() {
            @Override
            public PartitionKey route(ProtoContext context, PartitionDataKind kind, Object data) {
                if (kind != PartitionDataKind.Message || !(data instanceof ByteBuf)) {
                    return null;
                }
                return PartitionKey.newKey(1);
            }
        }, partition -> {
            controlRef[0] = partition.control();
            partition.byInitializer(ctx -> ctx.addLastDecoder("collector", new ByteBufPassThroughHandler()));
        }).nextDecoder("unmatched-record", new ByteBufUnmatchedRecordHandler(observedBuffers));

        ManagedPartitionChannel managed = openChannel(19, initializer);
        ByteBuf buffer = ByteBuf.wrap(new byte[] { 1, 2, 3 });

        try {
            controlRef[0].lockCreation();
            managed.getChannel().receiveData(buffer);

            Assertions.assertEquals(1, observedBuffers.size());
            Assertions.assertSame(buffer, observedBuffers.get(0));
            Assertions.assertEquals(0, buffer.refCnt());
        } finally {
            managed.close();
        }
    }
}
