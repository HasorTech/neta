/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.flow;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.codec.http.DefaultLastHttpContent;
import net.hasor.neta.codec.http.TestReceiveEvent;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "netaServer={0},transport={1},oneSlot={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2DuplexPartitionInteropTest extends Http2DuplexFlowTestSupport {
    public Http2DuplexPartitionInteropTest(boolean netaServer, String transport, boolean oneSlot) {
        super(netaServer, transport, oneSlot);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completedDuplexPartitionDeliversFragmentedAggregatedBody() throws Exception {
        this.partitionDrain(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completedDuplexPartitionWaitsForBlockedBodyAndTrailers() throws Exception {
        this.partitionDrain(true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancelWindowBlockedStreamReleasesItsBodyAndDoesNotRecreateItsPartition() throws Exception {
        this.cancelWithLiveSibling(8);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void incompleteNoErrorResetCancelsOnlyItsOwnPartition() throws Exception {
        this.cancelWithLiveSibling(0);
    }

    private void cancelWithLiveSibling(int code) throws Exception {
        for (Topology topology : new Topology[] { Topology.PARTITIONED, Topology.NESTED }) {
            try (Exchange exchange = new Exchange(8192, 2, topology)) {
                int stream = exchange.open(131091);
                int sibling = exchange.open(17);
                byte[] siblingBody = payload(17, sibling);
                byte[] prefix = java.util.Arrays.copyOfRange(siblingBody, 0, 8);
                exchange.jettyData(sibling, prefix, false).get(5, TimeUnit.SECONDS);
                exchange.netaData(sibling, prefix, false);
                assertTrue(waitUntil(() -> exchange.wireBytes(sibling) == 8 && exchange.jetty(sibling).size() == 8, 5000));
                exchange.jettyData(stream, new byte[] { 1, 2 }, false).get(5, TimeUnit.SECONDS);
                ByteBuf outgoing = exchange.netaData(stream, payload(131091, -stream), true);
                assertTrue(waitUntil(() -> exchange.jetty(stream).size() == 8192, 5000));
                exchange.barriers();
                assertEquals(1, outgoing.refCnt());
                exchange.reset(stream, code);

                assertTrue(waitUntil(() -> outgoing.refCnt() == 0, 5000));
                assertEquals(1, exchange.createdPartitions.get(stream).get());
                assertEquals(1, exchange.closedPartitions.get(stream).get());
                assertFalse(exchange.partitions.contains(PartitionKey.newKey(stream)));
                assertEquals(0, exchange.neta(stream).ends.get());
                exchange.jetty(stream).resume();

                assertTrue(exchange.partitions.contains(PartitionKey.newKey(sibling)));
                assertEquals(0, exchange.closedPartitions.get(sibling).get());
                exchange.neta(sibling).resume();
                exchange.jetty(sibling).resume();
                byte[] suffix = java.util.Arrays.copyOfRange(siblingBody, 8, siblingBody.length);
                exchange.jettyData(sibling, suffix, true).get(5, TimeUnit.SECONDS);
                exchange.netaData(sibling, suffix, true);
                exchange.awaitComplete(exchange.neta(sibling), siblingBody);
                exchange.awaitComplete(exchange.jetty(sibling), siblingBody);

                assertTrue(waitUntil(() -> exchange.closedPartitions.get(sibling).get() == 1, 5000));
                assertEquals(1, exchange.createdPartitions.get(sibling).get());
                assertFalse(exchange.partitions.contains(PartitionKey.newKey(sibling)));
                exchange.smallExchange();
                exchange.healthy();
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void noErrorResetPreservesTheCompletedClientResponse() throws Exception {
        this.resetCompletedResponse(false, false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void noErrorResetPreservesUnpublishedResponseContent() throws Exception {
        this.resetCompletedResponse(true, false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void noErrorResetPreservesTheResponseAndReleasesWindowBlockedOutput() throws Exception {
        this.resetCompletedResponse(false, true);
    }

    private void resetCompletedResponse(boolean upstream, boolean blockedOutput) throws Exception {
        for (Topology topology : new Topology[] { Topology.PARTITIONED, Topology.NESTED }) {
            try (Exchange exchange = new Exchange(8192, 1, topology)) {
                int length = blockedOutput ? 131091 : 4;
                int stream = exchange.open(length);
                byte[] body = payload(length, stream);
                ByteBuf outgoing = null;
                if (blockedOutput) {
                    outgoing = exchange.netaData(stream, payload(length, -stream), true);
                    assertTrue(waitUntil(() -> exchange.jetty(stream).size() == 8192, 5000));
                }
                exchange.neta(stream).resume();
                exchange.blockBeforePartition = upstream;
                exchange.blockReads = !upstream;
                if (upstream) {
                    exchange.jettyData(stream, java.util.Arrays.copyOfRange(body, 0, 2), false).get(5, TimeUnit.SECONDS);
                    exchange.barriers();
                    exchange.jettyData(stream, java.util.Arrays.copyOfRange(body, 2, 4), true).get(5, TimeUnit.SECONDS);
                } else {
                    exchange.jettyData(stream, body, true).get(5, TimeUnit.SECONDS);
                }
                exchange.barriers();
                assertTrue(waitUntil(() -> exchange.blockedPasses.get() > 0, 5000));
                if (outgoing != null) {
                    assertEquals(1, outgoing.refCnt());
                }
                exchange.reset(stream, 0);
                assertEquals(Boolean.valueOf(!netaServer), exchange.completedOnReset.get((long) stream));
                if (outgoing != null) {
                    assertEquals(0, outgoing.refCnt());
                    assertEquals(8192, exchange.jetty(stream).size());
                    exchange.jetty(stream).resume();
                }
                if (!netaServer) {
                    assertEquals(0, exchange.closedPartitions.get(stream).get());
                    assertTrue(exchange.partitions.contains(PartitionKey.newKey(stream)));
                } else {
                    assertEquals(0, exchange.neta(stream).ends.get());
                }
                exchange.blockReads = false;
                exchange.blockBeforePartition = false;
                if (upstream) {
                    TestReceiveEvent.publish(exchange.headerContext);
                } else if (!netaServer) {
                    TestReceiveEvent.publish(exchange.partitionContexts.get(stream));
                }
                if (!netaServer) {
                    exchange.awaitComplete(exchange.neta(stream), body);
                }

                assertTrue(waitUntil(() -> exchange.closedPartitions.get(stream).get() == 1, 5000));
                assertEquals(1, exchange.createdPartitions.get(stream).get());
                assertFalse(exchange.partitions.contains(PartitionKey.newKey(stream)));
                exchange.smallExchange();
                exchange.healthy();
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completeImplicitExchangeClosesItsLazilyCreatedPartition() throws Exception {
        for (Topology topology : new Topology[] { Topology.PARTITIONED, Topology.NESTED }) {
            try (Exchange exchange = new Exchange(8192, 1, topology)) {
                exchange.emptyExchange();
                assertTrue(waitUntil(() -> exchange.closedPartitions.get(1).get() == 1, 5000));
                assertEquals(1, exchange.createdPartitions.get(1).get());
                assertFalse(exchange.partitions.contains(PartitionKey.newKey(1)));
                exchange.smallExchange();
                exchange.healthy();
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void localCompletionWaitsForTheDirectBranchSendCallback() throws Exception {
        for (Topology topology : new Topology[] { Topology.PARTITIONED, Topology.NESTED }) {
            try (Exchange exchange = new Exchange(8192, 1, topology, Probe.DIRECT_SEND, 4096)) {
                int stream = exchange.open(4);
                byte[] body = payload(4, stream);
                exchange.neta(stream).resume();
                exchange.jetty(stream).resume();
                exchange.jettyData(stream, body, true).get(5, TimeUnit.SECONDS);
                exchange.awaitComplete(exchange.neta(stream), body);
                exchange.barriers();
                exchange.directSendStream = stream;
                ByteBuf outgoing = ByteBuf.wrap(body);
                exchange.partitionContexts.get(stream).sendData(new DefaultLastHttpContent(outgoing).streamId(stream)).get(5, TimeUnit.SECONDS);
                exchange.channel.flush().get(5, TimeUnit.SECONDS);
                exchange.awaitComplete(exchange.jetty(stream), body);

                assertEquals(1, exchange.directSendCallbacks.get());
                assertTrue(waitUntil(() -> outgoing.refCnt() == 0, 5000));
                assertTrue(waitUntil(() -> exchange.closedPartitions.get(stream).get() == 1, 5000));
                assertFalse(exchange.partitions.contains(PartitionKey.newKey(stream)));
                exchange.smallExchange();
                exchange.healthy();
            }
        }
    }

    private void partitionDrain(boolean paused) throws Exception {
        for (Topology topology : new Topology[] { Topology.PARTITIONED, Topology.NESTED }) {
            try (Exchange exchange = new Exchange(8192, 1, topology)) {
                int stream = exchange.open(4);
                byte[] toNeta = payload(4, stream);
                byte[] toJetty = payload(4, -stream);
                exchange.jetty(stream).resume();
                exchange.neta(stream).resume();
                exchange.netaData(stream, toJetty, true);
                exchange.awaitComplete(exchange.jetty(stream), toJetty);
                exchange.jettyData(stream, java.util.Arrays.copyOfRange(toNeta, 0, 2), false).get(5, TimeUnit.SECONDS);
                exchange.barriers();
                assertEquals(0, exchange.neta(stream).size());
                exchange.blockReads = paused;
                exchange.jettyData(stream, java.util.Arrays.copyOfRange(toNeta, 2, 4), !paused).get(5, TimeUnit.SECONDS);
                if (paused) {
                    HttpFields fields = new HttpFields();
                    fields.put("x-end", "complete");
                    MetaData trailers = new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
                    exchange.session.getStream(stream).headers(new HeadersFrame(stream, trailers, null, true), exchange.callback());
                    exchange.barriers();

                    assertTrue(waitUntil(() -> exchange.blockedPasses.get() > 0, 5000));
                    assertEquals(0, exchange.closedPartitions.get(stream).get());
                    assertTrue(exchange.partitions.contains(PartitionKey.newKey(stream)));
                    exchange.blockReads = false;
                    TestReceiveEvent.publish(exchange.partitionContexts.get(stream));
                }
                exchange.awaitComplete(exchange.neta(stream), toNeta);

                assertTrue(waitUntil(() -> exchange.closedPartitions.get(stream).get() == 1, 5000), exchange.errors.toString());
                assertEquals(1, exchange.createdPartitions.get(stream).get());
                assertFalse(exchange.partitions.contains(PartitionKey.newKey(stream)));
                assertEquals(paused ? "complete" : null, exchange.trailers.get(stream));
                exchange.smallExchange();
                exchange.healthy();
            }
        }
    }
}
