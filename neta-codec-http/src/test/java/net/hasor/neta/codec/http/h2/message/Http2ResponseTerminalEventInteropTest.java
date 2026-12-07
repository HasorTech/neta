/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.message;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.SoCloseException;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.codec.http.TestReceiveEvent;
import net.hasor.neta.codec.http.h2.Http2Context;
import net.hasor.neta.codec.http.h2.Http2ErrorCode;
import net.hasor.neta.codec.http.h2.Http2GoawayEvent;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.HTTP2Session;
import org.eclipse.jetty.http2.api.Stream;
import org.eclipse.jetty.http2.frames.GoAwayFrame;
import org.eclipse.jetty.http2.frames.ResetFrame;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},oneSlot={1},nested={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2ResponseTerminalEventInteropTest extends Http2ResponseRejectionInteropTestSupport {
    public Http2ResponseTerminalEventInteropTest(String transport, boolean oneSlot, boolean nested) {
        super(transport, oneSlot, nested);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void goawayEventCompletesWithoutAnAdditionalFlush() throws Exception {
        try (Peer peer = new Peer()) {
            peer.closing = true;
            peer.channel.fireEvent(Http2GoawayEvent.class, new Http2GoawayEvent(0, 0, 0, null));

            assertTrue(peer.peerClosed.await(5, TimeUnit.SECONDS), peer.errors.toString());
            assertEquals(Integer.valueOf(0), peer.goaways.poll(5, TimeUnit.SECONDS));
            peer.channel.close().get(5, TimeUnit.SECONDS);
            ExecutionException rejected = assertThrows(ExecutionException.class, () -> peer.channel.flush().get(5, TimeUnit.SECONDS));
            assertInstanceOf(SoCloseException.class, rejected.getCause());
            assertTrue(peer.errors.isEmpty(), peer.errors.toString());
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeResetBeforeResponseNotifiesTheChildBeforeClosingIt() throws Exception {
        this.nativeResetNotification(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeResetNotificationRemainsUsableAfterItsCallback() throws Exception {
        this.nativeResetNotification(true);
    }

    private void nativeResetNotification(boolean keepNotifications) throws Exception {
        for (boolean streamLocal : new boolean[] { false, true }) {
            try (Peer peer = new Peer(false, streamLocal)) {
                peer.keepNotifications = keepNotifications;
                int sibling = peer.open(false, true);
                int canceled = peer.open(false, true);
                assertTrue(peer.partitions.contains(PartitionKey.newKey(canceled)));
                peer.incompleteRemoteResets.put((long) canceled, Http2ErrorCode.CANCEL);
                CompletableFuture<Void> sent = new CompletableFuture<>();
                peer.session.getStream(canceled).reset(new ResetFrame(canceled, (int) Http2ErrorCode.CANCEL), peer.callback(sent));
                sent.get(5, TimeUnit.SECONDS);

                assertTrue(waitUntil(() -> peer.netaResets.containsKey((long) canceled), 5000), peer.errors.toString());
                peer.assertPartitionClosed(canceled);
                assertTrue(peer.partitions.contains(PartitionKey.newKey(sibling)));
                peer.response(sibling, 0, true);
                peer.awaitResponse(sibling, "");
                peer.assertPartitionClosed(sibling);
                peer.barrier();
                peer.healthy();

                assertEquals(Long.valueOf(Http2ErrorCode.CANCEL), peer.childResets.get(canceled), "child did not receive the native reset reason");
                assertEquals(Boolean.TRUE, peer.notifiedAtClose.get(canceled), "child was closed before notification");
                assertFalse(peer.childResets.containsKey(sibling));
                if (keepNotifications) {
                    Http2ResetEvent child = (Http2ResetEvent) peer.notifications.get(canceled);
                    assertNotNull(child);
                    assertEquals(canceled, child.streamId());
                    assertTrue(child.isRemote());
                    assertEquals(Http2ErrorCode.CANCEL, child.errorCode());
                    assertFalse(child.isResponseComplete());
                }
            }
        }
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeGoawayBeforeResponseNotifiesOnlyTheExcludedChild() throws Exception {
        this.nativeGoawayNotification(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeGoawayNotificationRemainsUsableAfterConnectionClose() throws Exception {
        this.nativeGoawayNotification(true);
    }

    private void nativeGoawayNotification(boolean keepNotifications) throws Exception {
        for (boolean streamLocal : new boolean[] { false, true }) {
            try (Peer peer = new Peer(false, streamLocal)) {
                peer.keepNotifications = keepNotifications;
                int sibling = peer.open(false, true);
                int excluded = peer.open(false, true);
                peer.incompleteRemoteResets.put((long) excluded, Http2ErrorCode.REFUSED_STREAM);
                peer.closing = true;
                CompletableFuture<Void> sent = new CompletableFuture<>();
                byte[] debug = new byte[] { 1, 2, 3 };
                assertTrue(((HTTP2Session) peer.session).goAway(new GoAwayFrame(sibling, 0, debug), peer.callback(sent)));
                sent.get(5, TimeUnit.SECONDS);

                assertTrue(waitUntil(() -> peer.netaResets.containsKey((long) excluded), 5000), peer.errors.toString());
                peer.assertPartitionClosed(excluded);
                assertEquals(Long.valueOf(sibling), peer.childGoaways.get(excluded));
                assertEquals(Boolean.TRUE, peer.notifiedAtClose.get(excluded));
                assertFalse(peer.childGoaways.containsKey(sibling));
                assertTrue(peer.partitions.contains(PartitionKey.newKey(sibling)));
                // Jetty has already admitted this fixture stream; retire its local record too.
                Stream nativeExcluded = peer.session.getStream(excluded);
                assertNotNull(nativeExcluded);
                CompletableFuture<Void> retired = new CompletableFuture<>();
                nativeExcluded.reset(new ResetFrame(excluded, (int) Http2ErrorCode.CANCEL), peer.callback(retired));
                retired.get(5, TimeUnit.SECONDS);
                peer.response(sibling, 0, true);
                peer.awaitResponse(sibling, "");
                peer.assertPartitionClosed(sibling);
                peer.channel.close().get(5, TimeUnit.SECONDS);

                assertTrue(peer.peerClosed.await(5, TimeUnit.SECONDS), peer.errors.toString());
                assertTrue(peer.errors.isEmpty(), peer.errors.toString());
                if (keepNotifications) {
                    Http2GoawayEvent child = (Http2GoawayEvent) peer.notifications.get(excluded);
                    assertNotNull(child);
                    assertTrue(child.isRemote());
                    assertEquals(sibling, child.lastAcceptedId());
                    assertEquals(0, child.errorCode());
                    assertArrayEquals(debug, child.debugData());
                }
            }
        }
    }

    @Test
    @Timeout(value = 60000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completedAndBlockedResponsesRetireWithoutLosingDelivery() throws Exception {
        try (Peer peer = new Peer()) {
            HttpField marker = new HttpField("x-retirement", "shared-dictionary-value");
            for (int i = 0; i < 32; i++) {
                int stream = peer.open((i & 1) == 0, true);
                HttpFields fields = new HttpFields();
                fields.add(marker);
                if (i == 0) {
                    int pushed = peer.push(stream, marker);
                    peer.headers(pushed, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields), true);

                    assertEquals(marker.getValue(), peer.awaitResponse(pushed, "").headers.get(marker.getName()));
                    peer.assertPartitionClosed(pushed);
                }
                peer.blocked = (i & 1) != 0;
                fields.put("content-length", "4");
                peer.headers(stream, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields), false);
                peer.data(stream, "body", true);
                if (peer.blocked) {
                    peer.barrier();
                    assertFalse(peer.received.containsKey(stream));
                    peer.blocked = false;
                    TestReceiveEvent.publish(peer.headerContext);
                }

                assertEquals(marker.getValue(), peer.awaitResponse(stream, "body").headers.get(marker.getName()));
                peer.assertPartitionClosed(stream);
                synchronized (peer.channel) {
                    assertEquals(0, peer.channel.findProtoContext(Http2Context.class).lastStreamId(), "completed response retained a connection stream record");
                }
            }
            peer.control(marker);
            peer.barrier();
            peer.healthy();
        }
    }
}
