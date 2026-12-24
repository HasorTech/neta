/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.routing;
import java.util.List;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoPartitionDuplex;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ProtoPartitionLifecycleTest extends ProtoPartitionTestSupport {
    @Test
    public void pendingCloseMustNotRemoveReplacementCreatedBySibling() throws Throwable {
        PartitionKey first = PartitionKey.newKey(1);
        PartitionKey second = PartitionKey.newKey(2);
        var duplex = new ProtoPartitionDuplex<PartitionMessage, PartitionMessage>(new MessagePartitionSelector());
        ProtoPartitionControl control = duplex.getControl();
        duplex.configDuplexer(null, ctx -> ctx.addLastDecoder("collector", new CollectingHandler() {
            @Override
            public void onClose(ProtoContext context) {
                if (first.equals(PartitionKey.findKey(context))) {
                    // Both originals are ready to close. Reuse the second key before its turn.
                    control.closePartition(second);
                    ((NetChannel) context.getChannel()).fireEvent(Integer.class, 2);
                }
            }
        }), null);

        ManagedPartitionChannel managed = openChannel(23, ctx -> ctx.addLast("partition", duplex));
        try {
            managed.getChannel().fireEvent(Integer.class, 1);
            managed.getChannel().fireEvent(Integer.class, 2);
            Assertions.assertTrue(control.requestClose(first));
            Assertions.assertTrue(control.requestClose(second));
            managed.getChannel().fireEvent(Integer.class, 0);

            Assertions.assertFalse(control.contains(first));
            Assertions.assertTrue(control.contains(second));
            Assertions.assertFalse(control.isClose(second));
        } finally {
            managed.close();
        }
    }

    @Test
    public void partitionPipelineShouldIsolateStateAndExposeLifecycleControl() throws Throwable {
        final ProtoPartitionControl[] controlRef = new ProtoPartitionControl[1];
        ManagedPartitionChannel managed = openChannel(1, pipe -> pipe.<PartitionMessage, PartitionMessage>nextPartition("partition", new MessagePartitionSelector(), partition -> {
            controlRef[0] = partition.control();
            partition.byInitializer(ctx -> ctx.addLastDecoder("collector", new CollectingHandler()));
        }).nextEncoder("pass-through", new PassThroughEncoder()));

        try {
            List<PartitionMessage> outbound = subscribeOutbound(managed.getChannel());

            managed.getChannel().receiveData(new PartitionMessage(1, "A", false));
            managed.getChannel().receiveData(new PartitionMessage(2, "X", false));

            Assertions.assertNotNull(controlRef[0]);
            Assertions.assertEquals(2, controlRef[0].partitionSize());
            Assertions.assertTrue(controlRef[0].contains(PartitionKey.newKey("1")));
            Assertions.assertTrue(controlRef[0].contains(PartitionKey.newKey("2")));

            Assertions.assertTrue(controlRef[0].closePartition(PartitionKey.newKey("1")));
            Assertions.assertFalse(controlRef[0].contains(PartitionKey.newKey("1")));
            Assertions.assertEquals(1, controlRef[0].partitionSize());

            managed.getChannel().receiveData(new PartitionMessage(1, "B", true));
            managed.getChannel().receiveData(new PartitionMessage(2, "Y", true));

            managed.getChannel().whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            Assertions.assertEquals(2, outbound.size());
            Assertions.assertEquals("B", outbound.get(0).getBody());
            Assertions.assertEquals("XY", outbound.get(1).getBody());

            controlRef[0].closeAllPartitions();

            Assertions.assertEquals(0, controlRef[0].partitionSize());
            Assertions.assertFalse(controlRef[0].contains(PartitionKey.newKey("2")));
        } finally {
            managed.close();
        }
    }

    @Test
    public void partitionPipelineShouldFreezeNewCreationAndResumeLater() throws Throwable {
        final ProtoPartitionControl[] controlRef = new ProtoPartitionControl[1];
        ManagedPartitionChannel managed = openChannel(2, pipe -> pipe.<PartitionMessage, PartitionMessage>nextPartition("partition", new MessagePartitionSelector(), partition -> {
            controlRef[0] = partition.control();
            partition.byInitializer(ctx -> ctx.addLastDecoder("collector", new CollectingHandler()));
        }).nextEncoder("pass-through", new PassThroughEncoder()));

        try {
            List<PartitionMessage> outbound = subscribeOutbound(managed.getChannel());

            managed.getChannel().receiveData(new PartitionMessage(1, "A", false));
            controlRef[0].lockCreation();

            managed.getChannel().receiveData(new PartitionMessage(1, "B", true));
            managed.getChannel().receiveData(new PartitionMessage(2, "DROP", true));

            managed.getChannel().whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            Assertions.assertEquals(1, outbound.size());
            Assertions.assertEquals("AB", outbound.get(0).getBody());
            Assertions.assertEquals(1, controlRef[0].partitionSize());
            Assertions.assertFalse(controlRef[0].contains(PartitionKey.newKey("2")));

            controlRef[0].unlockCreation();
            managed.getChannel().receiveData(new PartitionMessage(2, "OK", true));

            managed.getChannel().whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            Assertions.assertEquals(2, outbound.size());
            Assertions.assertEquals("OK", outbound.get(1).getBody());
            Assertions.assertTrue(controlRef[0].contains(PartitionKey.newKey("2")));
        } finally {
            managed.close();
        }
    }

    @Test
    public void partitionPipelineShouldRequestCloseAndCommitOnNextOwnerRound() throws Throwable {
        final ProtoPartitionControl[] controlRef = new ProtoPartitionControl[1];
        ManagedPartitionChannel managed = openChannel(20, pipe -> pipe.<PartitionMessage, PartitionMessage>nextPartition("partition", new MessagePartitionSelector(), partition -> {
            controlRef[0] = partition.control();
            partition.byInitializer(ctx -> ctx.addLastDecoder("collector", new CollectingHandler()));
        }).nextEncoder("pass-through", new PassThroughEncoder()));

        try {
            List<PartitionMessage> outbound = subscribeOutbound(managed.getChannel());
            PartitionKey key1 = PartitionKey.newKey("1");

            managed.getChannel().receiveData(new PartitionMessage(1, "A", false));

            Assertions.assertTrue(controlRef[0].requestClose(key1));
            Assertions.assertTrue(controlRef[0].contains(key1));
            Assertions.assertTrue(controlRef[0].isClose(key1));

            managed.getChannel().receiveData(new PartitionMessage(2, "B", true));

            Assertions.assertFalse(controlRef[0].contains(key1));
            Assertions.assertFalse(controlRef[0].isClose(key1));
            managed.getChannel().whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            Assertions.assertEquals(1, outbound.size());
            Assertions.assertEquals(2, outbound.get(0).getPartitionId());
            Assertions.assertEquals("B", outbound.get(0).getBody());
        } finally {
            managed.close();
        }
    }

    @Test
    public void partitionPipelineShouldRequestCloseAllAndCommitOnNextOwnerRound() throws Throwable {
        final ProtoPartitionControl[] controlRef = new ProtoPartitionControl[1];
        ManagedPartitionChannel managed = openChannel(21, pipe -> pipe.<PartitionMessage, PartitionMessage>nextPartition("partition", new MessagePartitionSelector(), partition -> {
            controlRef[0] = partition.control();
            partition.byInitializer(ctx -> ctx.addLastDecoder("collector", new CollectingHandler()));
        }).nextEncoder("pass-through", new PassThroughEncoder()));

        try {
            managed.getChannel().receiveData(new PartitionMessage(1, "A", false));
            managed.getChannel().receiveData(new PartitionMessage(2, "B", false));

            Assertions.assertEquals(2, controlRef[0].partitionSize());

            controlRef[0].requestCloseAll();

            Assertions.assertTrue(controlRef[0].isClose(PartitionKey.newKey("1")));
            Assertions.assertTrue(controlRef[0].isClose(PartitionKey.newKey("2")));

            managed.getChannel().fireEvent(Integer.class, 0);

            Assertions.assertEquals(0, controlRef[0].partitionSize());
            Assertions.assertFalse(controlRef[0].isClose(PartitionKey.newKey("1")));
            Assertions.assertFalse(controlRef[0].isClose(PartitionKey.newKey("2")));
        } finally {
            managed.close();
        }
    }
}
