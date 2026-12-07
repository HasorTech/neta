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
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ProtoPartitionFlowTest extends ProtoPartitionTestSupport {
    @Test
    public void partitionPipelineShouldFlushPendingOutputAfterDownstreamRecovery() throws Throwable {
        ProtoPartitionDuplex<PartitionMessage, PartitionMessage> duplexer = new ProtoPartitionDuplex<>(new MessagePartitionSelector());
        duplexer.configDuplexer(null, ctx -> ctx.addLastDecoder("splitter", new SplitOutputHandler()), null);

        ProtoContextCapture pipeline = new ProtoContextCapture();
        new NetManager().connectSync(new VrtSocketAddress(3), pipeline::capture, new VrtSoConfig());
        ProtoContext context = pipeline.context();
        ProtoQueue<PartitionMessage> rcvUp = new ProtoQueue<>(2);
        ProtoQueue<PartitionMessage> rcvDown = new ProtoQueue<>(1);

        rcvUp.offerMessage(new PartitionMessage(1, "A", false));
        rcvUp.offerMessage(new PartitionMessage(1, "B", false));

        duplexer.onInit("partition", 4, 1, context);

        ProtoStatus firstStatus = duplexer.onMessage(context, true, rcvUp, rcvDown, ProtoQueue.emptyRcv(), new ProtoQueue<PartitionMessage>(1));
        Assertions.assertEquals(ProtoStatus.Next, firstStatus);
        Assertions.assertEquals(1, rcvDown.queueSize());
        Assertions.assertEquals("A-1", rcvDown.peekMessage().getBody());
        Assertions.assertEquals(1, rcvUp.queueSize());

        Assertions.assertEquals("A-1", rcvDown.takeMessage().getBody());

        ProtoStatus secondStatus = duplexer.onMessage(context, true, ProtoQueue.emptyRcv(), rcvDown, ProtoQueue.emptyRcv(), new ProtoQueue<PartitionMessage>(1));
        Assertions.assertEquals(ProtoStatus.Next, secondStatus);
        Assertions.assertEquals(1, rcvDown.queueSize());
        Assertions.assertEquals("A-2", rcvDown.peekMessage().getBody());
        Assertions.assertEquals(1, rcvUp.queueSize());
    }

    @Test
    public void partitionPipelineShouldRestartRootDispatchAfterWritableRecovery() throws Throwable {
        List<String> downstream = new ArrayList<>();
        ProtoConfig limitedConfig = new ProtoConfig();
        limitedConfig.setRcvSlotSize(1);

        ProtoInitializer initializer = ProtoHelper.typed(PartitionMessage.class, PartitionMessage.class).nextPartition("partition", new MessagePartitionSelector(), partition -> partition.byInitializer(ctx -> ctx.addLastDecoder("splitter", new SplitOutputHandler()))).nextDecoder("collector", limitedConfig, new DownstreamCollectHandler(downstream)).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(4), initializer, new VrtSoConfig());
        channel.receiveData(new PartitionMessage(1, "A", false));

        Assertions.assertEquals(2, downstream.size());
        Assertions.assertEquals("A-1", downstream.get(0));
        Assertions.assertEquals("A-2", downstream.get(1));
    }

    @Test
    public void partitionPipelineShouldBatchSamePartitionMessagesInSingleBranchPass() throws Throwable {
        final List<Integer> batchSizes = new ArrayList<>();
        ProtoInitializer initializer = ProtoHelper.typed(PartitionMessage.class, PartitionMessage.class).nextPartition("partition", new MessagePartitionSelector(), partition -> partition.byInitializer(ctx -> ctx.addLastDecoder("batch-recorder", new BatchRecordHandler(batchSizes)))).build();

        VrtChannel channel = (VrtChannel) new NetManager().connectSync(new VrtSocketAddress(7), initializer, new VrtSoConfig());

        channel.receiveData(new PartitionMessage(1, "A", false), new PartitionMessage(1, "B", false), new PartitionMessage(1, "C", false));

        Assertions.assertEquals(1, batchSizes.size());
        Assertions.assertEquals(Integer.valueOf(3), batchSizes.get(0));
    }

    @Test
    public void partitionPipelineShouldPassThroughSendDirectionWithoutRouting() throws Throwable {
        ProtoPartitionDuplex<PartitionMessage, PartitionMessage> duplexer = new ProtoPartitionDuplex<>(new MessagePartitionSelector());
        duplexer.configDuplexer(null, ctx -> {
            ctx.addLastDecoder("collector", new CollectingHandler());
        }, null);

        ProtoContextCapture pipeline = new ProtoContextCapture();
        new NetManager().connectSync(new VrtSocketAddress(8), pipeline::capture, new VrtSoConfig());
        ProtoContext context = pipeline.context();
        ProtoQueue<PartitionMessage> sndUp = new ProtoQueue<>(2);
        ProtoQueue<PartitionMessage> sndDown = new ProtoQueue<>(1);

        sndUp.offerMessage(new PartitionMessage(1, "A", false));
        sndUp.offerMessage(new PartitionMessage(2, "B", false));

        duplexer.onInit("partition", 2, 2, context);

        ProtoStatus status = duplexer.onMessage(context, false, new ProtoQueue<>(1), new ProtoQueue<>(1), sndUp, sndDown);
        Assertions.assertEquals(ProtoStatus.Next, status);
        Assertions.assertEquals(1, sndDown.queueSize());
        Assertions.assertEquals("A", sndDown.peekMessage().getBody());
        Assertions.assertEquals(1, sndUp.queueSize());
    }
}
