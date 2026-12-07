/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.message;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2Context;
import net.hasor.neta.codec.http.h2.Http2ErrorCode;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.HTTP2Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.frames.PushPromiseFrame;
import org.eclipse.jetty.http2.frames.ResetFrame;
import org.eclipse.jetty.util.FuturePromise;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},oneSlot={1},nested={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2ResponsePushInteropTest extends Http2ResponseRejectionInteropTestSupport {
    public Http2ResponsePushInteropTest(String transport, boolean oneSlot, boolean nested) {
        super(transport, oneSlot, nested);
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void lateNativePromisesOnALocallyResetParentCancelWithoutPublishing() throws Exception {
        try (Peer peer = new Peer()) {
            int parent = peer.open(false, true);
            peer.expectedResetCode = Http2ErrorCode.CANCEL;
            peer.localResets.add((long) parent);
            peer.channel.fireEvent(Http2ResetEvent.class, new Http2ResetEvent(parent, Http2ErrorCode.CANCEL));
            peer.awaitLocalReset(parent);
            synchronized (peer.channel) {
                assertEquals(0, peer.channel.findProtoContext(Http2Context.class).lastStreamId(), "reset parent must retire before the late promises");
            }
            HttpField marker = new HttpField("x-late-history", "retained-dictionary-entry");
            for (int id = 2; id <= 64; id += 2) {
                peer.localResets.add((long) id);
                HttpFields fields = new HttpFields();
                fields.add(marker);
                MetaData.Request request = new MetaData.Request("GET", new HttpURI("https://localhost:" + peer.port + "/late"), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
                FuturePromise<Stream> promised = new FuturePromise<>();
                // Bypass Jetty parent admission to exercise an in-flight promise arriving after the client reset.
                ((HTTP2Session) peer.session).push(null, promised, new PushPromiseFrame(parent, request), new Stream.Listener.Adapter() {
                    @Override
                    public void onReset(Stream stream, ResetFrame frame) {
                        peer.observeReset(frame);
                    }
                });
                assertEquals(id, promised.get(5, TimeUnit.SECONDS).getId());
                peer.awaitLocalReset(id);

                assertTrue(peer.promises.isEmpty(), "late promise published to application");
                assertFalse(peer.created.containsKey(id));
                assertFalse(peer.received.containsKey(id));
                synchronized (peer.channel) {
                    assertEquals(0, peer.channel.findProtoContext(Http2Context.class).lastStreamId(), "late promise retained a stream");
                }
            }
            peer.control(marker);
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientRequestsCannotUseNativePushStreams() throws Exception {
        for (boolean staged : new boolean[] { false, true }) {
            for (boolean responseStarted : new boolean[] { false, true }) {
                try (Peer peer = new Peer()) {
                    int parent = peer.open(false, true);
                    HttpField marker = new HttpField("x-tail", "push-ownership");
                    int rejected = peer.push(parent, marker);
                    int sibling = peer.push(parent, marker);
                    if (responseStarted) {
                        HttpFields fields = new HttpFields();
                        fields.add(marker);
                        peer.headers(rejected, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields), false);
                        peer.barrier();
                    }
                    peer.localResets.add((long) rejected);
                    HttpObject invalid = staged ? new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/invalid").scheme("https") : new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/invalid").scheme("https");
                    peer.channel.sendData(invalid.streamId(rejected)).get(5, TimeUnit.SECONDS);
                    assertFalse(peer.sentHeaders.contains((long) rejected), "client request HEADERS escaped on a push stream");
                    peer.awaitLocalReset(rejected);
                    HttpFields fields = new HttpFields();
                    fields.add(marker);
                    peer.headers(sibling, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields), true);
                    peer.headers(parent, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields), true);

                    assertEquals(marker.getValue(), peer.awaitResponse(sibling, "").headers.get(marker.getName()));
                    assertEquals(marker.getValue(), peer.awaitResponse(parent, "").headers.get(marker.getName()));
                    peer.assertPartitionClosed(sibling);
                    peer.assertPartitionClosed(parent);
                    assertFalse(peer.received.containsKey(rejected));
                    peer.control(marker);
                    peer.control(marker);
                    peer.healthy();
                }
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fragmentedPromiseKeepsFollowingNativeJettyCompressionState() throws Exception {
        try (Peer peer = new Peer()) {
            int parent = peer.open(false, true);
            String value = "abcdefghijklmnopqrstuvwxyz".repeat(64);
            HttpField marker = new HttpField("x-tail", "retained-tail");
            HttpFields fields = new HttpFields();
            fields.add("x-probe", value);
            fields.add(marker);
            MetaData.Request request = new MetaData.Request("GET", new HttpURI((StringUtils.equals("TCP", this.transport) ? "http" : "https") + "://localhost:" + peer.port + "/pushed"), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
            peer.barrier();
            ByteBuffer block = ByteBuffer.allocate(8192);
            ((HTTP2Session) peer.session).getGenerator().getHpackEncoder().encode(block, request);
            assertTrue(block.position() > 512);
            byte[] first = ByteBuffer.allocate(5).putInt(2).put(block.array()[0]).array();
            // Jetty 9.4 emits only unfragmented PUSH_PROMISE; retain its HPACK context and reframe on its connection.
            peer.writeFrames(wireFrame(5, 0, parent, first), wireFrame(9, 4, parent, java.util.Arrays.copyOfRange(block.array(), 1, block.position())));

            assertTrue(waitUntil(() -> peer.promises.containsKey(2L), 5000), peer.errors.toString());
            assertEquals(value, peer.promises.get(2L).get("x-probe"));
            assertEquals("retained-tail", peer.promises.get(2L).get("x-tail"));
            assertEquals("/pushed", peer.promises.get(2L).get(":path"));
            HttpFields response = new HttpFields();
            response.add(marker);
            peer.headers(parent, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, response), true);

            assertEquals("retained-tail", peer.awaitResponse(parent, "").headers.get("x-tail"));
            assertEquals(2, peer.wireHeaders.get((long) parent).length);
            peer.control(marker);
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void normallyCompletedParentRejectsLatePushOnTheNativeConnection() throws Exception {
        try (Peer peer = new Peer()) {
            int parent = peer.open(false, true);
            peer.headers(parent, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, new HttpFields()), true);
            peer.awaitResponse(parent, "");

            String scheme = StringUtils.equals("TCP", this.transport) ? "http" : "https";
            HttpURI uri = new HttpURI(scheme + "://localhost:" + peer.port + "/pushed");
            MetaData.Request promised = new MetaData.Request("GET", uri, org.eclipse.jetty.http.HttpVersion.HTTP_2, new HttpFields());
            ByteBuffer block = ByteBuffer.allocate(4096);
            ((HTTP2Session) peer.session).getGenerator().getHpackEncoder().encode(block, promised);
            block.flip();
            byte[] payload = ByteBuffer.allocate(4 + block.remaining()).putInt(2).put(block).array();

            peer.expectedGoaway = (int) Http2ErrorCode.PROTOCOL_ERROR;
            peer.writeFrames(wireFrame(5, 4, parent, payload));
            peer.assertConnectionError((int) Http2ErrorCode.PROTOCOL_ERROR);
            assertTrue(peer.promises.isEmpty());
            assertTrue(peer.peerResets.isEmpty());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void reservedRemotePushRejectsWindowUpdates() throws Exception {
        for (int increment : new int[] { 0, 1, Integer.MAX_VALUE }) {
            try (Peer peer = new Peer()) {
                int parent = peer.open(false, true);
                int pushed = peer.push(parent, new HttpField("x-reserved", "window"));
                peer.expectedGoaway = 1;
                peer.writeFrames(wireFrame(8, 0, pushed, ByteBuffer.allocate(4).putInt(increment).array()));

                peer.assertConnectionError(1);
                assertTrue(peer.received.isEmpty());
                assertTrue(peer.peerResets.isEmpty());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void reservedRemotePushRejectsDataBeforeHeaders() throws Exception {
        for (int length : new int[] { 0, 1 }) {
            try (Peer peer = new Peer()) {
                int parent = peer.open(false, true);
                int pushed = peer.push(parent, new HttpField("x-reserved", "data"));
                peer.expectedGoaway = 1;
                peer.writeFrames(wireFrame(0, 0, pushed, new byte[length]));

                peer.assertConnectionError(1);
                assertTrue(peer.received.isEmpty());
                assertTrue(peer.peerResets.isEmpty());
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void reservedPushPriorityPreservesFollowingNativeResponse() throws Exception {
        try (Peer peer = new Peer()) {
            int parent = peer.open(false, true);
            int pushed = peer.push(parent, new HttpField("x-reserved", "priority"));
            peer.writeFrames(wireFrame(2, 0xff, pushed, new byte[] { 0, 0, 0, 0, (byte) 0xff }));
            peer.barrier();
            assertTrue(peer.received.isEmpty());
            peer.response(pushed, 4, false);
            peer.data(pushed, "body", true);
            peer.awaitResponse(pushed, "body");
            peer.assertPartitionClosed(pushed);
            peer.response(parent, 0, true);
            peer.awaitResponse(parent, "");
            peer.assertPartitionClosed(parent);
            peer.barrier();
            peer.healthy();
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void shortPromiseMandatoryFieldsCloseWithFrameSizeError() throws Exception {
        for (boolean padded : new boolean[] { false, true }) {
            for (int length = 0; length < (padded ? 5 : 4); length++) {
                try (Peer peer = new Peer()) {
                    int parent = peer.open(false, true);
                    peer.expectedGoaway = 6;
                    peer.writeFrames(wireFrame(5, padded ? 12 : 4, parent, new byte[length]));
                    peer.assertPromiseConnectionError(6);
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void promisePaddingCannotOverlapTheIdOrExceedThePayload() throws Exception {
        for (int padding : new int[] { 1, 2, 3, 4, 5, 255 }) {
            try (Peer peer = new Peer()) {
                int parent = peer.open(false, true);
                peer.expectedGoaway = 1;
                peer.writeFrames(wireFrame(5, 12, parent, new byte[] { (byte) padding, 0, 0, 0, 2 }));
                peer.assertPromiseConnectionError(1);
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void paddedPromisesPreserveFieldsAcrossContinuationAndFollowingNativeHeaders() throws Exception {
        try (Peer peer = new Peer()) {
            int parent = peer.open(false, true);
            HttpField marker = new HttpField("x-padded-push", "shared-dictionary-value");
            int promised = 2;

            for (boolean fragmented : new boolean[] { false, true }) {
                for (int padding : new int[] { 0, 1, 255 }) {
                    HttpFields fields = new HttpFields();
                    fields.add(marker);
                    MetaData.Request request = new MetaData.Request("GET", new HttpURI((StringUtils.equals("TCP", this.transport) ? "http" : "https") + "://localhost:" + peer.port + "/padded-" + promised), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
                    ByteBuffer block = ByteBuffer.allocate(8192);
                    ((HTTP2Session) peer.session).getGenerator().getHpackEncoder().encode(block, request);
                    int firstLength = fragmented ? 0 : block.position();
                    ByteBuffer payload = ByteBuffer.allocate(5 + firstLength + padding);
                    payload.put((byte) padding).putInt(promised | 0x80000000).put(block.array(), 0, firstLength);
                    // Ignore the reserved ID bit and undefined flag; padding must not enter HPACK.
                    peer.writeFrames(wireFrame(5, 0x88 | (fragmented ? 0 : 4), parent, payload.array()));
                    if (fragmented) {
                        peer.writeFrames(wireFrame(9, 4, parent, java.util.Arrays.copyOf(block.array(), block.position())));
                    }
                    long id = promised;
                    assertTrue(waitUntil(() -> peer.promises.containsKey(id), 5000), peer.errors.toString());
                    assertEquals(marker.getValue(), peer.promises.get(id).get(marker.getName()));
                    assertEquals("/padded-" + promised, peer.promises.get(id).get(":path"));
                    peer.barrier();
                    promised += 2;
                }
            }
            assertEquals(6, peer.promises.size());
            HttpFields response = new HttpFields();
            response.add(marker);
            peer.headers(parent, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, response), true);

            assertEquals(marker.getValue(), peer.awaitResponse(parent, "").headers.get(marker.getName()));
            assertEquals(2, peer.wireHeaders.get((long) parent).length, "following response must reuse the shared table");
            peer.control(marker);
            peer.healthy();
        }
    }
}
