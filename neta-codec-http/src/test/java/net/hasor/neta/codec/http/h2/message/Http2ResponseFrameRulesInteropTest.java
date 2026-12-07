/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.message;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.HTTP2Session;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},oneSlot={1},nested={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2ResponseFrameRulesInteropTest extends Http2ResponseRejectionInteropTestSupport {
    public Http2ResponseFrameRulesInteropTest(String transport, boolean oneSlot, boolean nested) {
        super(transport, oneSlot, nested);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unfinishedHeaderBlockOverBudgetClosesWithoutPublishingResponse() throws Exception {
        try (Peer peer = new Peer()) {
            int stream = peer.open(false, true);
            peer.barrier();
            peer.expectedGoaway = 11;
            peer.writeFrames(wireFrame(1, 0, stream, new byte[0]), wireFrame(9, 0, stream, new byte[16384]), wireFrame(9, 0, stream, new byte[16384]), wireFrame(9, 0, stream, new byte[16384]));
            assertEquals(Integer.valueOf(11), peer.goaways.poll(5, TimeUnit.SECONDS), peer.errors.toString());
            HTTP2Session session = (HTTP2Session) peer.session;
            // Jetty can defer the session callback while its application still owns the unfinished response.
            assertTrue(waitUntil(() -> session.getEndPoint().isInputShutdown() || !session.getEndPoint().isOpen(), 5000), peer.errors.toString());
            assertTrue(peer.channel.isClose(), "Neta must initiate the close");
            peer.channel.close().get(5, TimeUnit.SECONDS);

            assertEquals(11, peer.localGoaway.get());
            assertTrue(peer.received.isEmpty());
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shortHeadersMandatoryFieldsCloseWithFrameSizeError() throws Exception {
        for (int flags : new int[] { 8, 32, 40 }) {
            int prefix = flags == 8 ? 1 : flags == 32 ? 5 : 6;
            for (int length = 0; length < prefix; length++) {
                try (Peer peer = new Peer()) {
                    int stream = peer.open(false, true);
                    peer.expectedGoaway = 6;
                    peer.writeFrames(wireFrame(1, flags | 5, stream, new byte[length]));
                    peer.assertPromiseConnectionError(6);
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void headersPaddingCannotOverlapPriorityOrExceedPayload() throws Exception {
        for (int flags : new int[] { 8, 40 }) {
            for (int padding : new int[] { 1, 5, 255 }) {
                try (Peer peer = new Peer()) {
                    int stream = peer.open(false, true);
                    byte[] payload = new byte[flags == 8 ? 1 : 6];
                    payload[0] = (byte) padding;
                    peer.expectedGoaway = 1;
                    peer.writeFrames(wireFrame(1, flags | 5, stream, payload));
                    peer.assertPromiseConnectionError(1);
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void paddedPriorityHeadersPreserveContinuationAndNativeDictionary() throws Exception {
        try (Peer peer = new Peer()) {
            HttpField marker = new HttpField("x-header-prefix", "shared-dictionary-value");
            int firstLength = 0;

            for (int flags : new int[] { 0, 8, 32, 40 }) {
                boolean padded = (flags & 8) != 0;
                boolean priority = (flags & 32) != 0;

                for (int padding : padded ? new int[] { 0, 1, 255 } : new int[] { 0 }) {
                    for (int fragment : new int[] { 0, 1, -1 }) {
                        int stream = peer.open(false, true);
                        HttpFields fields = new HttpFields();
                        fields.add(marker);
                        fields.add("x-tail", "retained-tail");
                        ByteBuffer block = ByteBuffer.allocate(4096);
                        ((HTTP2Session) peer.session).getGenerator().getHpackEncoder().encode(block, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields));
                        if (firstLength == 0) {
                            firstLength = block.position();
                        } else {
                            assertTrue(block.position() < firstLength, "following block must use native HPACK state");
                        }
                        int first = fragment < 0 ? block.position() : fragment;
                        ByteBuffer payload = ByteBuffer.allocate((padded ? 1 : 0) + (priority ? 5 : 0) + first + padding);
                        if (padded) {
                            payload.put((byte) padding);
                        }
                        if (priority) {
                            payload.putInt(fragment == 0 ? 0 : 0x80000000).put((byte) (fragment == 0 ? 0 : 255));
                        }
                        payload.put(block.array(), 0, first);
                        peer.writeFrames(wireFrame(1, flags | 0x80 | (fragment < 0 ? 4 : 0), stream, payload.array()));
                        if (fragment >= 0) {
                            peer.writeFrames(wireFrame(9, 0xff, stream, java.util.Arrays.copyOfRange(block.array(), first, block.position())));
                        }
                        // Finish through Jetty's stream API so its lifecycle follows the wire state.
                        peer.data(stream, "", true);
                        ResponseData response = peer.awaitResponse(stream, "");
                        assertEquals(marker.getValue(), response.headers.get(marker.getName()));
                        assertEquals("retained-tail", response.headers.get("x-tail"));
                        peer.assertPartitionClosed(stream);
                    }
                }
            }
            peer.control(marker);
            peer.barrier();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void malformedDataPaddingClosesBothOpenAndCompletedResponses() throws Exception {
        for (boolean complete : new boolean[] { false, true }) {
            for (int length : new int[] { 0, 1, 2, 255 }) {
                try (Peer peer = new Peer()) {
                    int stream = peer.open(false, true);
                    peer.response(stream, 0, complete);
                    if (complete) {
                        peer.awaitResponse(stream, "");
                        peer.assertPartitionClosed(stream);
                    }
                    peer.barrier();
                    byte[] payload = new byte[length];
                    if (length > 0) {
                        payload[0] = (byte) length;
                    }
                    peer.expectedGoaway = length == 0 ? 6 : 1;
                    peer.writeFrames(wireFrame(0, 0xff, stream, payload));

                    peer.assertConnectionError(peer.expectedGoaway);
                    assertEquals(complete ? 1 : 0, peer.received.size());
                    assertTrue(peer.peerResets.isEmpty());
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void paddedDataPreservesBodyAndNativeEmptyTermination() throws Exception {
        try (Peer peer = new Peer()) {
            for (int padding : new int[] { 0, 1, 255 }) {
                int stream = peer.open(false, true);
                peer.response(stream, 4, false);
                ByteBuffer payload = ByteBuffer.allocate(padding + 5);
                payload.put((byte) padding).put("body".getBytes(StandardCharsets.US_ASCII));
                peer.writeFrames(wireFrame(0, 0xfe, stream, payload.array()));
                peer.barrier();
                assertFalse(peer.received.containsKey(stream));
                peer.data(stream, "", true);
                peer.awaitResponse(stream, "body");
                peer.assertPartitionClosed(stream);
            }
            int following = peer.open(false, true);
            peer.response(following, 0, true);
            peer.awaitResponse(following, "");
            peer.assertPartitionClosed(following);
            peer.barrier();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void interruptedHeaderBlockRejectsControlsAndUnknownExtensions() throws Exception {
        for (int type : new int[] { 0, 1, 3, 4, 6, 8, 9, 240 }) {
            try (Peer peer = new Peer()) {
                int stream = peer.open(false, true);
                int interruptedStream = type == 4 || type == 6 ? 0 : type == 1 || type == 9 ? stream + 2 : stream;
                byte[] payload = new byte[type == 3 || type == 8 ? 4 : type == 6 ? 8 : 0];
                if (type == 8) {
                    payload[3] = 1;
                }
                peer.expectedGoaway = 1;
                peer.writeFrames(wireFrame(1, 1, stream, new byte[0]), wireFrame(type, type == 1 ? 5 : type == 9 ? 4 : 0, interruptedStream, payload));

                peer.assertPromiseConnectionError(1);
                assertTrue(peer.peerResets.isEmpty());
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void streamFramesCannotUseConnectionZero() throws Exception {
        for (int type : new int[] { 0, 1, 2, 3, 5, 9 }) {
            try (Peer peer = new Peer()) {
                peer.open(false, true);
                byte[] payload = new byte[type == 2 ? 5 : type == 3 || type == 5 ? 4 : 0];
                if (type == 5) {
                    payload[3] = 2;
                }
                peer.expectedGoaway = 1;
                peer.writeFrames(wireFrame(type, type == 1 || type == 5 || type == 9 ? 4 : 0, 0, payload));

                peer.assertPromiseConnectionError(1);
                assertTrue(peer.peerResets.isEmpty());
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void decodedHeaderListOverflowClosesBeforeFollowingDictionaryReferences() throws Exception {
        for (int limit : new int[] { 0, 256, 8192 }) {
            try (Peer peer = new Peer(0, limit)) {
                int bad = peer.open(false, true);
                int next = peer.open(false, true);
                peer.barrier();
                HttpFields fields = new HttpFields();
                HttpField marker = new HttpField("x-after-limit", "retained");
                if (limit > 0) {
                    for (int i = 0; i < (limit == 8192 ? 300 : 1); i++) {
                        fields.add("x-limit", limit == 8192 ? "v" : "a".repeat(256));
                    }
                    fields.add(marker);
                }
                // Bypass the peer's outbound size guard to exercise the receiver, retaining independent HPACK state.
                org.eclipse.jetty.http2.hpack.HpackEncoder encoder = new org.eclipse.jetty.http2.hpack.HpackEncoder();
                ByteBuffer block = ByteBuffer.allocate(8192);
                encoder.encode(block, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields));
                byte[] badBlock = java.util.Arrays.copyOf(block.array(), block.position());
                assertTrue(badBlock.length <= limit * 4L + 32);
                assertTrue(limit != 8192 || badBlock.length < 512, "repeated fields must stay compact");
                HttpFields following = new HttpFields();
                following.add(marker);
                block.clear();
                encoder.encode(block, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, following));
                peer.expectedGoaway = 11;
                peer.writeFrames(wireFrame(1, 5, bad, badBlock), wireFrame(1, 5, next, java.util.Arrays.copyOf(block.array(), block.position())));
                assertEquals(Integer.valueOf(11), peer.goaways.poll(5, TimeUnit.SECONDS), peer.errors.toString());
                HTTP2Session session = (HTTP2Session) peer.session;
                assertTrue(waitUntil(() -> session.getEndPoint().isInputShutdown() || !session.getEndPoint().isOpen(), 5000), peer.errors.toString());
                assertTrue(peer.channel.isClose());
                peer.channel.close().get(5, TimeUnit.SECONDS);

                assertEquals(11, peer.localGoaway.get());
                assertTrue(peer.received.isEmpty());
                assertTrue(peer.errors.isEmpty(), peer.errors.toString());
            }
        }
    }
}
