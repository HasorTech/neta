/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.routing.ProtoPartitionControl;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "streamLocal={0},oneSlot={1},nested={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2PartitionControlTest extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean local : new boolean[] { false, true }) {
            for (boolean one : new boolean[] { false, true }) {
                for (boolean nested : new boolean[] { false, true }) {
                    result.add(new Object[] { local, one, nested });
                }
            }
        }

        return result;
    }

    private final boolean streamLocal;
    private final boolean oneSlot;
    private final boolean nested;

    public Http2PartitionControlTest(boolean streamLocal, boolean oneSlot, boolean nested) {
        this.streamLocal = streamLocal;
        this.oneSlot = oneSlot;
        this.nested = nested;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetBeforeResponseClosesOnlyTheAffectedPartition() throws Throwable {
        try (Exchange exchange = new Exchange()) {
            exchange.open(1);
            exchange.open(3);
            exchange.reset(3);

            exchange.assertClosed(3);
            assertTrue(exchange.control.contains(PartitionKey.newKey(1)));

            exchange.respond(1);

            exchange.assertClosed(1);
            exchange.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void goawayBeforeResponseClosesOnlyTheExcludedPartition() throws Throwable {
        try (Exchange exchange = new Exchange()) {
            exchange.open(1);
            exchange.open(3);
            exchange.goaway(1);

            exchange.assertClosed(3);
            assertTrue(exchange.control.contains(PartitionKey.newKey(1)));

            exchange.respond(1);

            exchange.assertClosed(1);
            exchange.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetNotifiesTheChildBeforeItsCloseCallback() throws Throwable {
        try (Exchange exchange = new Exchange()) {
            exchange.open(1);
            exchange.open(3);
            exchange.reset(3);

            assertEquals(Long.valueOf(Http2ErrorCode.CANCEL), exchange.resets.get(3L), "child did not receive the reset reason");
            assertEquals(Boolean.TRUE, exchange.notifiedAtClose.get(3L), "close preceded the reset notification");
            assertFalse(exchange.resets.containsKey(1L));
            exchange.assertClosed(3);

            exchange.respond(1);
            exchange.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void goawayNotifiesOnlyExcludedChildrenBeforeClosingThem() throws Throwable {
        try (Exchange exchange = new Exchange()) {
            exchange.open(1);
            exchange.open(3);
            exchange.goaway(1);

            assertEquals(Long.valueOf(1), exchange.goaways.get(3L), "child did not receive the GOAWAY boundary");
            assertEquals(Boolean.TRUE, exchange.notifiedAtClose.get(3L), "close preceded the GOAWAY notification");
            assertFalse(exchange.goaways.containsKey(1L));
            exchange.assertClosed(3);

            exchange.respond(1);
            exchange.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resetNotificationSurvivesItsCallbackAndPartitionClose() throws Throwable {
        try (Exchange exchange = new Exchange()) {
            exchange.keepNotifications = true;
            exchange.open(1);
            exchange.open(3);
            exchange.reset(3);
            exchange.assertClosed(3);
            Http2ResetEvent child = (Http2ResetEvent) exchange.notifications.get(3L);
            assertNotNull(child);
            AbstractHttp2Event original = exchange.connectionNotification(Http2ResetEvent.class);
            assertNotSame(original, child);
            original.release();

            assertEquals(3, child.streamId());
            assertTrue(child.isRemote());
            assertEquals(Http2ErrorCode.CANCEL, child.errorCode());
            assertFalse(child.isResponseComplete());
            child.release();
            child.release();
            exchange.respond(1);

            exchange.assertClosed(1);
            exchange.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void goawayNotificationsHaveIndependentDeferredLifetimes() throws Throwable {
        try (Exchange exchange = new Exchange()) {
            exchange.keepNotifications = true;
            exchange.open(1);
            exchange.open(3);
            exchange.open(5);
            byte[] debug = new byte[] { 1, 2, 3 };
            exchange.goaway(1, debug);

            exchange.assertClosed(3);
            exchange.assertClosed(5);
            Http2GoawayEvent first = (Http2GoawayEvent) exchange.notifications.get(3L);
            Http2GoawayEvent second = (Http2GoawayEvent) exchange.notifications.get(5L);
            assertNotNull(first);
            assertNotNull(second);
            AbstractHttp2Event original = exchange.connectionNotification(Http2GoawayEvent.class);
            assertNotSame(original, first);
            assertNotSame(original, second);
            assertNotSame(first, second);
            original.release();

            assertTrue(first.isRemote());
            assertEquals(1, first.lastAcceptedId());
            assertArrayEquals(debug, first.debugData());
            first.debugData()[0] = 99;
            first.release();

            assertTrue(second.isRemote());
            assertEquals(1, second.lastAcceptedId());
            assertEquals(0, second.errorCode());
            assertArrayEquals(debug, second.debugData());
            assertFalse(exchange.notifications.containsKey(1L));

            exchange.respond(1);

            exchange.assertClosed(1);
            exchange.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rawQueuedCompleteResponseSurvivesNoErrorReset() throws Throwable {
        try (Exchange exchange = new Exchange(false, true)) {
            exchange.keepNotifications = true;
            exchange.open(1, false);
            exchange.responseHeaders(1);
            exchange.pauseConsumer = true;
            exchange.data(1, "ab", false);
            exchange.data(1, "cd", true);
            exchange.assertHealthy();
            ByteBuf queued = exchange.queuedContent.get(1L);
            assertNotNull(queued);
            assertEquals(1, queued.refCnt());

            exchange.reset(1, Http2ErrorCode.NO_ERROR);

            assertTrue(((Http2ResetEvent) exchange.notifications.get(1L)).isResponseComplete());
            assertTrue(exchange.control.contains(PartitionKey.newKey(1)));
            assertEquals(0, exchange.closed.get(1L).get());
            assertEquals(1, queued.refCnt());

            exchange.resume(1);

            assertTrue(waitUntil(() -> StringUtils.equals("abcd", exchange.bodies.get(1L)), 1000), "complete response did not drain");
            assertEquals("abcd", exchange.bodies.get(1L));
            assertEquals(Integer.valueOf(1), exchange.terminals.get(1L));
            assertEquals(0, queued.refCnt());
            exchange.assertClosed(1);
            exchange.open(3);
            exchange.respond(3);

            exchange.assertClosed(3);
            exchange.assertNoStreamState();
            exchange.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rawQueuedAcceptedResponseSurvivesGoaway() throws Throwable {
        try (Exchange exchange = new Exchange(false, true)) {
            exchange.open(1);
            exchange.open(3);
            exchange.responseHeaders(1);
            exchange.pauseConsumer = true;
            exchange.data(1, "ab", false);
            exchange.data(1, "cd", true);
            exchange.assertHealthy();
            ByteBuf queued = exchange.queuedContent.get(1L);
            assertNotNull(queued);

            exchange.goaway(1);

            exchange.assertClosed(3);
            assertFalse(exchange.goaways.containsKey(1L));
            assertTrue(exchange.control.contains(PartitionKey.newKey(1)));
            assertEquals(1, queued.refCnt());

            exchange.resume(1);

            assertTrue(waitUntil(() -> StringUtils.equals("abcd", exchange.bodies.get(1L)), 1000), "accepted response did not drain");
            assertEquals("abcd", exchange.bodies.get(1L));
            assertEquals(Integer.valueOf(1), exchange.terminals.get(1L));
            assertEquals(0, queued.refCnt());
            exchange.assertClosed(1);
            exchange.assertNoStreamState();
            exchange.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rawCanceledPartialResponseReleasesItsQueueWithoutRecreatingThePartition() throws Throwable {
        try (Exchange exchange = new Exchange(false, true)) {
            exchange.open(1);
            exchange.open(3);
            exchange.responseHeaders(1);
            exchange.pauseConsumer = true;
            exchange.data(1, "ab", false);
            ByteBuf queued = exchange.queuedContent.get(1L);
            assertNotNull(queued);
            assertEquals(1, queued.refCnt());

            exchange.reset(1);

            exchange.assertClosed(1);
            assertEquals(0, queued.refCnt());
            exchange.pauseConsumer = false;
            exchange.data(1, "cd", true);

            assertNull(exchange.bodies.get(1L));
            assertNull(exchange.terminals.get(1L));

            exchange.respond(3);

            exchange.assertClosed(3);
            exchange.assertClosed(1);
            exchange.assertNoStreamState();
            exchange.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void duplicateManagersShareOneConnectionLifecycle() throws Throwable {
        try (Exchange exchange = new Exchange(true)) {
            exchange.open(1);
            exchange.open(3);
            exchange.reset(3);

            exchange.assertClosed(3);
            assertEquals(Long.valueOf(Http2ErrorCode.CANCEL), exchange.resets.get(3L));

            exchange.respond(1);

            exchange.assertClosed(1);
            exchange.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failedInitialNotificationDoesNotRetainARegistration() throws Throwable {
        try (Exchange exchange = new Exchange()) {
            exchange.open(3, false);
            exchange.assertLifecycle(streamLocal ? 1 : 0, false);
            exchange.throwOnNotification = 3;
            exchange.reset(3);

            exchange.assertClosed(3);
            assertEquals(Long.valueOf(Http2ErrorCode.CANCEL), exchange.resets.get(3L));
            assertEquals(Boolean.TRUE, exchange.notifiedAtClose.get(3L));
            exchange.assertLifecycle(0, true);
            if (!streamLocal) {
                assertEquals(1, exchange.pipe.channelInboundErrors().size());
                Throwable failure = exchange.pipe.channelInboundErrors().poll();
                assertInstanceOf(SoRcvException.class, failure);
                assertSame(exchange.notificationFailure, failure.getCause());
            }
            exchange.assertHealthy();
            exchange.throwOnNotification = 0;
            exchange.open(5);
            exchange.respond(5);

            exchange.assertClosed(5);
            exchange.assertNoStreamState();
            exchange.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void thrownGoawayNotificationDoesNotPreventSiblingCleanup() throws Throwable {
        try (Exchange exchange = new Exchange()) {
            exchange.open(1);
            exchange.open(3);
            exchange.open(5);
            exchange.throwOnNotification = 3;
            exchange.goaway(1);
            for (long stream : new long[] { 3, 5 }) {
                assertEquals(Long.valueOf(1), exchange.goaways.get(stream));
                assertEquals(Boolean.TRUE, exchange.notifiedAtClose.get(stream));
                exchange.assertClosed(stream);
            }

            assertFalse(exchange.goaways.containsKey(1L));
            assertTrue(exchange.control.contains(PartitionKey.newKey(1)));

            exchange.respond(1);

            exchange.assertClosed(1);
            exchange.assertNoStreamState();
            exchange.assertHealthy();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completedPartitionsDoNotRetainRegistrationsOrHalfCloseState() throws Throwable {
        try (Exchange exchange = new Exchange()) {
            for (int stream = 1; stream < 128; stream += 2) {
                exchange.open(stream);
                exchange.respond(stream);

                exchange.assertClosed(stream);
                exchange.assertNoStreamState();
            }
            exchange.assertHealthy();
            exchange.pipe.channel().close().get();
            exchange.assertLifecycle(0, true);
        }
    }

    private final class Exchange implements AutoCloseable {
        final NetManager                    manager             = new NetManager();
        final HpackEncoder                  peer                = new HpackEncoder(4096);
        final Map<Long, AtomicInteger>      created             = new ConcurrentHashMap<>();
        final Map<Long, AtomicInteger>      closed              = new ConcurrentHashMap<>();
        final Map<Long, Long>               resets              = new ConcurrentHashMap<>();
        final Map<Long, Long>               goaways             = new ConcurrentHashMap<>();
        final Map<Long, Boolean>            notifiedAtClose     = new ConcurrentHashMap<>();
        final Map<Long, AbstractHttp2Event> notifications       = new ConcurrentHashMap<>();
        final Map<Long, ProtoContext>       consumers           = new ConcurrentHashMap<>();
        final Map<Long, ByteBuf>            queuedContent       = new ConcurrentHashMap<>();
        final Map<Long, String>             bodies              = new ConcurrentHashMap<>();
        final Map<Long, Integer>            terminals           = new ConcurrentHashMap<>();
        final IllegalStateException         notificationFailure = new IllegalStateException("partition-notification-test");
        final VirtualPipe                   pipe;
        final Http2DecoderContent           connection;
        ProtoContext          root;
        ProtoPartitionControl control;
        long                  throwOnNotification;
        boolean               keepNotifications;
        boolean               pauseConsumer;

        private Exchange() throws Throwable {
            this(false);
        }

        private Exchange(boolean duplicate) throws Throwable {
            this(duplicate, false);
        }

        private Exchange(boolean duplicate, boolean raw) throws Throwable {
            ProtoConfig config = new ProtoConfig();
            if (oneSlot) {
                config.setRcvSlotSize(1);
                config.setSndSlotSize(1);
            }
            ProtoInitializer leaf = ctx -> {
                if (streamLocal || duplicate) {
                    ctx.addLast("lifecycle", config, new Http2ObjectStreamManager(this.control, new Http2ObjectPartitionPolicy()));
                }
                if (!raw) {
                    ctx.addLastDecoder("aggregate", config, new HttpResponseAggregator(1024));
                }
                ctx.addLastDecoder("consumer", config, new ProtoHandler<HttpObject, HttpObject>() {
                    long stream;

                    @Override
                    public void onInit(String name, int size, ProtoContext context) {
                        this.stream = Long.parseLong(PartitionKey.findKey(context).getKey());
                        consumers.put(this.stream, context);
                        created.computeIfAbsent(this.stream, key -> new AtomicInteger()).incrementAndGet();
                        closed.computeIfAbsent(this.stream, key -> new AtomicInteger());
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof Http2ResetEvent reset) {
                            assertEquals(this.stream, reset.streamId());
                            assertTrue(reset.isRemote());
                            assertNull(resets.put(this.stream, reset.errorCode()));
                            retainOrRelease(this.stream, reset);
                            this.failNotificationIfRequested();
                            return false;
                        }
                        if (event.getData() instanceof Http2GoawayEvent goaway) {
                            assertTrue(goaway.isRemote());
                            assertNull(goaways.put(this.stream, goaway.lastAcceptedId()));
                            retainOrRelease(this.stream, goaway);
                            this.failNotificationIfRequested();
                            return false;
                        }

                        return true;
                    }

                    private void failNotificationIfRequested() {
                        if (this.stream == throwOnNotification) {
                            throw notificationFailure;
                        }
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
                        if (pauseConsumer) {
                            HttpObject next = src.peekMessage();
                            if (next instanceof HttpContent) {
                                queuedContent.putIfAbsent(this.stream, ((HttpContent) next).content());
                            }
                            return ProtoStatus.Next;
                        }

                        while (src.hasMore()) {
                            HttpObject message = src.takeMessage();
                            try {
                                if (!raw) {
                                    assertInstanceOf(FullHttpResponse.class, message);
                                }
                                assertFalse(message.isBad());
                                if (message instanceof HttpContent) {
                                    bodies.merge(this.stream, utf8(((HttpContent) message).content()), String::concat);
                                }
                                if (message instanceof LastHttpContent) {
                                    terminals.merge(this.stream, 1, Integer::sum);
                                }
                            } finally {
                                message.release();
                            }
                        }

                        return ProtoStatus.Next;
                    }

                    @Override
                    public void onClose(ProtoContext context) {
                        notifiedAtClose.put(this.stream, resets.containsKey(this.stream) || goaways.containsKey(this.stream));
                        closed.get(this.stream).incrementAndGet();
                    }
                });
            };
            this.pipe = openVirtualPipe(this.manager, ctx -> {
                this.root = ctx;
                ctx.addLast("http2", config, new Http2ObjectDuplex(false));
                ProtoHelper.typed(HttpObject.class, HttpObject.class).nextPartition("streams", config, new Http2ObjectPartitionSelector(), parts -> {
                    this.control = parts.control();
                    Http2ObjectPartitionPolicy policy = new Http2ObjectPartitionPolicy();
                    parts.policy(policy).byDefault(defaultCtx -> {
                        if (!streamLocal || duplicate) {
                            defaultCtx.addLast("lifecycle", new Http2ObjectStreamManager(this.control, policy));
                        }
                    }).byInitializer(child -> {
                        if (nested) {
                            child.addLast("nested", config, ProtoHelper.<HttpObject, HttpObject>typedRoutingAsDefault("leaf", leaf).build());
                        } else {
                            leaf.config(child);
                        }
                    });
                }).build().config(ctx);
            }, VrtSoConfig.asClient());
            this.connection = this.pipe.channel().findProtoContext(Http2DecoderContent.class);
            free(receiveAndOutBound(this.pipe, Http2Frame.settings(0, new byte[0])));
            free(receiveAndOutBound(this.pipe, Http2Frame.settingsAck()));
        }

        private void open(long stream) throws Exception {
            this.open(stream, true);
        }

        private void open(long stream, boolean endLocal) throws Exception {
            HttpRequest request = endLocal ? new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/", ByteBuf.EMPTY) : new DefaultHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/");
            request.scheme("https").streamId(stream);
            if (request instanceof FullHttpRequest) {
                ((FullHttpRequest) request).setHeader("host", "example.test");
            }
            this.pipe.channel().sendData(request).get();
            if (!endLocal) {
                DefaultLastHttpHeaders fields = new DefaultLastHttpHeaders();
                fields.streamId(stream);
                fields.setHeader("host", "example.test");
                fields.setHeader("content-length", "4");
                this.pipe.channel().sendData(fields).get();
            }
            free(receiveAndOutBound(this.pipe));

            assertTrue(this.control.contains(PartitionKey.newKey(stream)));
            assertEquals(1, this.created.get(stream).get());
        }

        private void reset(long stream) {
            this.reset(stream, Http2ErrorCode.CANCEL);
        }

        private void reset(long stream, long code) {
            free(receiveAndOutBound(this.pipe, Http2Frame.rstStream(stream, ByteBuffer.allocate(4).putInt((int) code).array())));
        }

        private void responseHeaders(long stream) {
            HttpHeaders fields = headers(":status", "200", "content-length", "4");
            try {
                free(receiveAndOutBound(this.pipe, Http2Frame.headers(stream, Http2Flags.END_HEADERS, this.peer.encode(fields))));
            } finally {
                fields.release();
            }
        }

        private void data(long stream, String body, boolean end) {
            free(receiveAndOutBound(this.pipe, Http2Frame.data(stream, end ? Http2Flags.END_STREAM : 0, body.getBytes(java.nio.charset.StandardCharsets.US_ASCII))));
        }

        private void resume(long stream) {
            this.pauseConsumer = false;
            TestReceiveEvent.publish(this.consumers.get(stream));
        }

        private void goaway(int last) {
            this.goaway(last, new byte[0]);
        }

        private void goaway(int last, byte[] debug) {
            free(receiveAndOutBound(this.pipe, Http2Frame.goaway(ByteBuffer.allocate(8 + debug.length).putInt(last).putInt(0).put(debug).array())));
        }

        private void retainOrRelease(long stream, AbstractHttp2Event event) {
            if (this.keepNotifications) {
                assertNull(this.notifications.put(stream, event));
            } else {
                event.release();
            }
        }

        private AbstractHttp2Event connectionNotification(Class<? extends AbstractHttp2Event> type) {
            for (SoEvent event : this.pipe.channelEvents()) {
                if (type.isInstance(event.getData())) {
                    return type.cast(event.getData());
                }
            }
            throw new AssertionError("Missing connection event " + type.getSimpleName());
        }

        private void respond(long stream) {
            HttpHeaders fields = headers(":status", "200");
            try {
                free(receiveAndOutBound(this.pipe, Http2Frame.headers(stream, Http2Flags.END_HEADERS | Http2Flags.END_STREAM, this.peer.encode(fields))));
            } finally {
                fields.release();
            }
        }

        private void assertClosed(long stream) {
            assertFalse(this.control.contains(PartitionKey.newKey(stream)), "terminated stream partition retained: " + stream);
            assertEquals(1, this.created.get(stream).get());
            assertEquals(1, this.closed.get(stream).get());
        }

        private void assertHealthy() {
            assertTrue(this.pipe.channelInboundErrors().isEmpty(), this.pipe.channelInboundErrors().toString());
            assertTrue(this.pipe.channelOutboundErrors().isEmpty(), this.pipe.channelOutboundErrors().toString());
            assertFalse(this.pipe.channel().isClose());
        }

        private void assertLifecycle(int expectedRegistrations, boolean emptyStates) throws Throwable {
            synchronized (this.pipe.channel()) {
                // Joining the real registration group exposes stale owners through its count.
                // The probe has no stream and releases its temporary registration immediately.
                Http2ObjectStreamManager.Lifecycle lifecycle = this.connection.registerPartitions(this.root, this.control, new Http2ObjectPartitionPolicy());
                try {
                    assertEquals(expectedRegistrations + 1, lifecycle.registrations, "unexpected partition registration count");
                    if (emptyStates) {
                        for (Long id : this.created.keySet()) {
                            PartitionKey key = PartitionKey.newKey(id);
                            assertFalse(this.control.contains(key), "completed partition retained");
                            assertFalse(this.control.isInputFinished(key), "completed partition retained input state");
                        }
                    }
                } finally {
                    this.connection.unregisterPartitions(this.control, lifecycle);
                }
            }
        }

        private void assertNoStreamState() throws Throwable {
            this.assertLifecycle(streamLocal ? 0 : 1, true);
        }

        @Override
        public void close() throws Exception {
            try {
                this.manager.shutdown();
            } finally {
                this.notifications.values().forEach(AbstractHttp2Event::release);
                free(drainQueue(this.pipe.channelInbound()));
                free(drainQueue(this.pipe.channelOutbound()));
                for (SoEvent event : this.pipe.channelEvents()) {
                    if (event.getData() instanceof AbstractHttp2Event) {
                        ((AbstractHttp2Event) event.getData()).release();
                    }
                }
            }
        }
    }
}
