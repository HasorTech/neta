/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.message;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.codec.http.HttpMethod;
import net.hasor.neta.codec.http.TestReceiveEvent;
import net.hasor.neta.codec.http.h2.Http2Context;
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
public class Http2HeadResponseAggregationInteropTest extends Http2ResponseRejectionInteropTestSupport {
    public Http2HeadResponseAggregationInteropTest(String transport, boolean oneSlot, boolean nested) {
        super(transport, oneSlot, nested);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aggregatedHeadPreservesRepresentationLengthBeyondBodyLimit() throws Exception {
        this.aggregatedHeadLengths("32768", Long.toString(Long.MAX_VALUE));
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aggregatedHeadPreservesRepresentationLengthWithinBodyLimit() throws Exception {
        this.aggregatedHeadLengths("0", "16", "1024");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aggregatedHeadDoesNotInventRepresentationLength() throws Exception {
        this.aggregatedHeadLengths((String) null);
    }

    private void aggregatedHeadLengths(String... lengths) throws Exception {
        try (Peer peer = new Peer()) {
            for (String length : lengths) {
                int stream = peer.open(false, true, HttpMethod.HEAD);
                HttpFields fields = new HttpFields();
                if (length != null) {
                    fields.put("content-length", length);
                }
                peer.headers(stream, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields), true);

                assertTrue(waitUntil(() -> peer.received.containsKey(stream) || !peer.errors.isEmpty(), 5000), peer.errors.toString());
                assertTrue(peer.errors.isEmpty(), peer.errors.toString());
                assertEquals(length, peer.awaitResponse(stream, "").headers.get("content-length"));
                peer.assertPartitionClosed(stream);
            }
            int sibling = peer.open(false, true);
            HttpFields fields = new HttpFields();
            fields.put("content-length", "4");
            peer.headers(sibling, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields), false);
            peer.data(sibling, "body", true);
            peer.awaitResponse(sibling, "body");

            peer.assertPartitionClosed(sibling);
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void aggregatedResponsesRetainAdmissionUntilTheirConsumerReleasesThem() throws Exception {
        try (Peer peer = new Peer(true, false)) {
            HttpField marker = new HttpField("x-retirement", "shared-dictionary-value");
            for (int i = 0; i < 16; i++) {
                int stream = peer.open(true, true);
                peer.blocked = true;
                HttpFields fields = new HttpFields();
                fields.add(marker);
                fields.put("content-length", "4");
                peer.headers(stream, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields), false);
                peer.data(stream, "body", true);
                peer.barrier();
                assertFalse(peer.received.containsKey(stream));
                synchronized (peer.channel) {
                    assertEquals(stream, peer.channel.findProtoContext(Http2Context.class).lastStreamId());
                }
                peer.blocked = false;
                TestReceiveEvent.publish(peer.headerContext);

                assertEquals(marker.getValue(), peer.awaitResponse(stream, "body").headers.get(marker.getName()));
                peer.assertPartitionClosed(stream);
                synchronized (peer.channel) {
                    assertEquals(0, peer.channel.findProtoContext(Http2Context.class).lastStreamId());
                }
            }
            peer.control(marker);
            peer.healthy();
        }
    }
}
