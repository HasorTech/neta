/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.flow;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.codec.http.h2.Http2GoawayEvent;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.HTTP2Session;
import org.eclipse.jetty.http2.frames.HeadersFrame;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "netaServer={0},transport={1},oneSlot={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2DuplexGoawayInteropTest extends Http2DuplexFlowTestSupport {
    public Http2DuplexGoawayInteropTest(boolean netaServer, String transport, boolean oneSlot) {
        super(netaServer, transport, oneSlot);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ordinaryChannelCloseAnnouncesItsBoundaryToTheNativePeer() throws Exception {
        for (Topology topology : new Topology[] { Topology.PARTITIONED, Topology.NESTED }) {
            try (Exchange exchange = new Exchange(8192, 2, topology)) {
                int stream = exchange.open(4);
                exchange.neta(stream).resume();
                exchange.jetty(stream).resume();
                byte[] body = payload(4, stream);
                exchange.jettyData(stream, body, true).get(5, TimeUnit.SECONDS);
                exchange.netaData(stream, body, true);
                exchange.awaitComplete(exchange.neta(stream), body);
                exchange.awaitComplete(exchange.jetty(stream), body);
                exchange.barriers();
                exchange.expectClientGoaway = true;
                exchange.channel.close().get(5, TimeUnit.SECONDS);

                assertTrue(exchange.jettyClosed.await(5, TimeUnit.SECONDS), "native peer did not complete closure: " + exchange.errors);
                assertEquals(1, exchange.peerGoaways.get(), "native peer did not receive exactly one GOAWAY");
                assertEquals(netaServer ? stream : 0, exchange.peerGoawayLast.get());
                assertEquals(1, exchange.closedPartitions.get(stream).get());
                assertTrue(exchange.errors.isEmpty(), exchange.errors.toString());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ordinaryCloseWaitsForTheNativePeerToRestoreBodyCredit() throws Exception {
        for (Topology topology : new Topology[] { Topology.PARTITIONED, Topology.NESTED }) {
            try (Exchange exchange = new Exchange(8192, 2, topology)) {
                int stream = exchange.open(20000);
                byte[] body = payload(20000, stream);
                exchange.neta(stream).resume();
                exchange.jettyData(stream, body, true).get(5, TimeUnit.SECONDS);
                exchange.awaitComplete(exchange.neta(stream), body);
                ByteBuf held = exchange.netaData(stream, body, true);
                exchange.awaitBytes(stream, body.length, 8192);
                exchange.barriers();
                assertEquals(1, held.refCnt());
                exchange.expectClientGoaway = true;
                var closing = exchange.channel.close();
                assertThrows(java.util.concurrent.TimeoutException.class, () -> closing.get(100, TimeUnit.MILLISECONDS));
                assertEquals(0, exchange.peerGoaways.get(), "GOAWAY preceded the queued response/request body");
                exchange.jetty(stream).resume();
                exchange.awaitComplete(exchange.jetty(stream), body);
                closing.get(5, TimeUnit.SECONDS);

                assertTrue(exchange.jettyClosed.await(5, TimeUnit.SECONDS), exchange.errors.toString());
                assertEquals(0, held.refCnt());
                assertEquals(1, exchange.peerGoaways.get());
                assertEquals(netaServer ? stream : 0, exchange.peerGoawayLast.get());
                assertEquals(1, exchange.closedPartitions.get(stream).get());
                assertTrue(exchange.errors.isEmpty(), exchange.errors.toString());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientGoawayDoesNotCancelExistingDuplexPartitions() throws Exception {
        for (Topology topology : new Topology[] { Topology.PARTITIONED, Topology.NESTED }) {
            try (Exchange exchange = new Exchange(8192, 2, topology)) {
                int stream = exchange.open(4);
                byte[] body = payload(4, stream);
                byte[] prefix = java.util.Arrays.copyOfRange(body, 0, 2);
                exchange.jettyData(stream, prefix, false).get(5, TimeUnit.SECONDS);
                exchange.netaData(stream, prefix, false);
                exchange.barriers();
                exchange.expectClientGoaway = true;
                if (netaServer) {
                    assertTrue(exchange.session.close(0, "draining", exchange.callback()));
                } else {
                    exchange.channel.fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, 0, 0, new byte[0]));
                    exchange.channel.flush().get(5, TimeUnit.SECONDS);
                }

                assertTrue(waitUntil(() -> exchange.clientGoaways.get() == 1, 5000), exchange.errors.toString());
                assertEquals(0, exchange.closedPartitions.get(stream).get(), "GOAWAY canceled an existing request");
                assertTrue(exchange.partitions.contains(PartitionKey.newKey(stream)));
                exchange.neta(stream).resume();
                exchange.jetty(stream).resume();
                byte[] suffix = java.util.Arrays.copyOfRange(body, 2, 4);
                exchange.jettyData(stream, suffix, true).get(5, TimeUnit.SECONDS);
                exchange.netaData(stream, suffix, true);
                exchange.awaitComplete(exchange.neta(stream), body);
                exchange.awaitComplete(exchange.jetty(stream), body);

                assertTrue(waitUntil(() -> exchange.closedPartitions.get(stream).get() == 1, 5000));
                assertEquals(1, exchange.createdPartitions.get(stream).get());
                assertFalse(exchange.partitions.contains(PartitionKey.newKey(stream)));
                if (netaServer) {
                    exchange.channel.fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, stream, 0, new byte[0]));
                    exchange.channel.flush().get(5, TimeUnit.SECONDS);
                }

                assertTrue(exchange.jettyClosed.await(5, TimeUnit.SECONDS), "GOAWAY handshake did not complete: " + exchange.errors);
                assertTrue(waitUntil(() -> exchange.serverGoaways.get() == 1, 5000));
                assertTrue(exchange.errors.isEmpty(), exchange.errors.toString());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sentGoawayDiscardsLateHeadersButKeepsTheNativePeerDictionary() throws Exception {
        for (Topology topology : new Topology[] { Topology.PARTITIONED, Topology.NESTED }) {
            try (Exchange exchange = new Exchange(8192, 2, topology)) {
                int stream = exchange.open(4);
                exchange.expectClientGoaway = true;
                exchange.channel.fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, netaServer ? stream : 0, 0, new byte[0]));
                exchange.channel.flush().get(5, TimeUnit.SECONDS);
                exchange.barriers();
                HttpFields fields = new HttpFields();
                fields.put("x-end", "late-dictionary-entry");
                MetaData.Request late = new MetaData.Request("GET", new HttpURI((StringUtils.equals(transport, "TCP") ? "http" : "https") + "://localhost:" + exchange.port + "/late"), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
                ByteBuffer block = ByteBuffer.allocate(4096);
                ((HTTP2Session) exchange.session).getGenerator().getHpackEncoder().encode(block, late);
                int owner = netaServer ? 3 : stream;
                byte[] first = netaServer ? new byte[] { block.array()[0] } : ByteBuffer.allocate(5).putInt(2).put(block.array()[0]).array();
                // Model in-flight frames using the established Jetty connection and its live HPACK dictionary.
                exchange.writeFrames(wireFrame(netaServer ? 1 : 5, netaServer ? 1 : 0, owner, first), wireFrame(9, 4, owner, Arrays.copyOfRange(block.array(), 1, block.position())));
                exchange.barriers();
                int ignored = netaServer ? 3 : 2;
                assertFalse(exchange.createdPartitions.containsKey(ignored));
                assertFalse(exchange.netaReceived.containsKey(ignored));
                assertFalse(exchange.partitions.contains(PartitionKey.newKey(ignored)));
                assertEquals(0, exchange.closedPartitions.get(stream).get());
                exchange.neta(stream).resume();
                exchange.jetty(stream).resume();
                byte[] body = payload(4, stream);
                exchange.jettyData(stream, body, false).get(5, TimeUnit.SECONDS);
                exchange.session.getStream(stream).headers(new HeadersFrame(stream, new MetaData(org.eclipse.jetty.http.HttpVersion.HTTP_2, fields), null, true), exchange.callback());
                exchange.netaData(stream, body, true);
                exchange.awaitComplete(exchange.neta(stream), body);
                exchange.awaitComplete(exchange.jetty(stream), body);

                assertEquals("late-dictionary-entry", exchange.trailers.get(stream));
                assertEquals(1, exchange.indexedTrailers.get(), "trailer must reuse the discarded block's dictionary entry");
                assertTrue(exchange.jettyClosed.await(5, TimeUnit.SECONDS), exchange.errors.toString());
                assertTrue(waitUntil(() -> exchange.clientGoaways.get() == 1 && exchange.serverGoaways.get() == 1, 5000));
                assertTrue(waitUntil(() -> exchange.closedPartitions.get(stream).get() == 1, 5000));
                assertEquals(1, exchange.createdPartitions.get(stream).get());
                assertTrue(exchange.errors.isEmpty(), exchange.errors.toString());
            }
        }
    }

    private static ByteBuffer wireFrame(int type, int flags, int stream, byte[] payload) {
        ByteBuffer frame = ByteBuffer.allocate(9 + payload.length);
        frame.put((byte) (payload.length >>> 16)).put((byte) (payload.length >>> 8)).put((byte) payload.length);
        frame.put((byte) type).put((byte) flags).putInt(stream).put(payload).flip();
        return frame;
    }
}
