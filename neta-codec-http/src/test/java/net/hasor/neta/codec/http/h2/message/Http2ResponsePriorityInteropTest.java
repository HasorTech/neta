/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.message;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.codec.http.h2.Http2ErrorCode;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.MetaData;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},oneSlot={1},nested={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2ResponsePriorityInteropTest extends Http2ResponseRejectionInteropTestSupport {
    public Http2ResponsePriorityInteropTest(String transport, boolean oneSlot, boolean nested) {
        super(transport, oneSlot, nested);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void idlePrioritiesDoNotOpenStreamsOrPreventFollowingRequests() throws Exception {
        try (Peer peer = new Peer()) {
            peer.writeFrames(wireFrame(2, 0xff, 100, new byte[5]), wireFrame(2, 0xff, 101, new byte[5]));
            peer.barrier();
            int stream = peer.open(false, true);
            assertEquals(1, stream);
            HttpField marker = new HttpField("x-idle-priority", "retained");
            HttpFields fields = new HttpFields();
            fields.add(marker);
            peer.headers(stream, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields), true);

            assertEquals("retained", peer.awaitResponse(stream, "").headers.get(marker.getName()));
            peer.assertPartitionClosed(stream);
            peer.control(marker);
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidIdlePriorityClosesWithoutResettingAnUnopenedStream() throws Exception {
        for (int stream : new int[] { 100, 101 }) {
            for (int size : new int[] { 0, 4, 5, 6 }) {
                try (Peer peer = new Peer()) {
                    peer.expectedGoaway = size == 5 ? 1 : 6;
                    byte[] payload = new byte[size];
                    if (size == 5) {
                        ByteBuffer.wrap(payload).putInt(stream);
                    }
                    peer.writeFrames(wireFrame(2, 0xff, stream, payload));

                    assertTrue(waitUntil(() -> peer.localGoaway.get() >= 0 || !peer.netaResets.isEmpty(), 5000), peer.errors.toString());
                    assertTrue(peer.netaResets.isEmpty(), "idle stream cannot be reset: " + peer.netaResets);
                    peer.assertPromiseConnectionError(peer.expectedGoaway);
                    assertTrue(peer.peerResets.isEmpty());
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedPriorityOnAnOpenStreamPreservesItsSibling() throws Exception {
        try (Peer peer = new Peer()) {
            peer.expectedResetCode = Http2ErrorCode.FRAME_SIZE_ERROR;
            for (int size : new int[] { 0, 4, 6 }) {
                int bad = peer.open(false, true);
                int sibling = peer.open(false, true);
                peer.response(bad, 4, false);
                peer.data(bad, "bo", false);
                HttpField marker = new HttpField("x-priority-control", "retained");
                HttpFields fields = new HttpFields();
                fields.add(marker);
                fields.add("content-length", "4");
                peer.headers(sibling, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields), false);
                peer.data(sibling, "bo", false);
                peer.localResets.add((long) bad);
                long ping = ++peer.ping;
                peer.writeFrames(wireFrame(2, 0, bad, new byte[size]), wireFrame(6, 0, 0, ByteBuffer.allocate(8).putLong(ping).array()));
                assertEquals(Long.valueOf(ping), peer.pongs.poll(5, TimeUnit.SECONDS), peer.errors.toString());
                peer.awaitLocalReset(bad);

                assertNull(peer.received.get(bad));
                peer.assertPartitionClosed(bad);
                assertTrue(peer.partitions.contains(PartitionKey.newKey(sibling)));
                peer.data(sibling, "dy", true);

                assertEquals("retained", peer.awaitResponse(sibling, "body").headers.get(marker.getName()));
                peer.assertPartitionClosed(sibling);
                peer.control(marker);
                peer.healthy();
            }
        }
    }
}
