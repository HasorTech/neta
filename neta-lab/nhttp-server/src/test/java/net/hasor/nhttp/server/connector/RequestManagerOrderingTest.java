/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.StringView;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import net.hasor.nhttp.server.ResponseOutputLimits;
import net.hasor.nhttp.server.ServerConfig;
import net.hasor.nhttp.server.internal.InternalBodyChannel;
import net.hasor.nhttp.server.internal.RequestContext;
import net.hasor.nhttp.server.internal.RequestManager;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class RequestManagerOrderingTest {
    @Test
    public void failedBodyCleanupStillSchedulesTheFollowingHttp1Request() throws Exception {
        List<String> order = new ArrayList<>();
        ByteBuf payload = ByteBuf.wrap(new byte[] { 1 });

        try (Harness h = new Harness(2, ctx -> order.add(ctx.httpRequest.uri()))) {
            assertTrue(h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/first", failingContent(payload))));
            assertTrue(h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/next", ByteBuf.EMPTY)));
            h.executor.runNext();

            assertEquals(0, payload.refCnt());
            assertEquals(1, h.manager.getActiveCount());
            assertEquals(1, h.executor.tasks.size());
            h.executor.runNext();

            assertEquals(List.of("/first", "/next"), order);
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    @Test
    public void failedRejectedBodyCleanupStillSendsTheTerminalResponse() throws Exception {
        List<String> order = new ArrayList<>();
        ByteBuf payload = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf header = ByteBuf.wrap(new byte[] { 'o', 'k' });

        try (Harness h = new Harness(1, ctx -> fail("rejected request reached the worker"))) {
            RequestContext rejected = h.request(0, HttpVersion.HTTP_1_1, "/rejected", failingContent(payload));
            ((DefaultHttpHeaders) rejected.httpHeaders).addHeader("X-Owned", StringView.request(header, 0, 2));
            header.release();
            h.manager.reject(rejected, () -> order.add("503"));

            assertEquals(List.of("503"), order);
            assertEquals(0, payload.refCnt());
            assertEquals(0, header.refCnt());
            assertEquals(0, h.manager.getActiveCount());
        } finally {
            if (header.refCnt() > 0) {
                header.release();
            }
        }
    }

    private static HttpContent failingContent(ByteBuf payload) {
        return new DefaultLastHttpContent(payload) {
            @Override
            public void release() {
                super.release();
                throw new IllegalStateException("injected body release failure");
            }
        };
    }

    @Test
    public void rejectedHttp2AdmissionCannotSendContinueAfterItsFinalResponse() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(1, ctx -> ctx.asyncStarted = true)) {
            RequestContext first = h.request(0, HttpVersion.HTTP_2_0, "/first", ByteBuf.EMPTY);
            RequestContext rejected = h.request(0, HttpVersion.HTTP_2_0, "/rejected", ByteBuf.EMPTY);

            assertTrue(h.manager.tryDispatch(first));
            h.executor.runNext();
            assertFalse(h.manager.tryDispatch(rejected));
            h.manager.reject(rejected, () -> order.add("503"));
            h.manager.continueResponse(rejected.channel, HttpVersion.HTTP_2_0, rejected.bodyChannel, () -> order.add("100"));
            assertEquals(List.of("503"), order);
            h.manager.releaseSlot(first);
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    @Test
    public void continueWaitsForEarlierAsyncCompletionAndPrecedesItsWorker() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(2, ctx -> {
            order.add(ctx.httpRequest.uri());
            ctx.asyncStarted = StringUtils.equals(ctx.httpRequest.uri(), "/first");
        })) {
            RequestContext first = h.request(0, HttpVersion.HTTP_1_0, "/first", ByteBuf.EMPTY);
            RequestContext second = h.request(0, HttpVersion.HTTP_1_1, "/second", ByteBuf.EMPTY);

            assertTrue(h.manager.tryDispatch(first));
            assertTrue(h.manager.tryDispatch(second));
            h.manager.continueResponse(second.channel, HttpVersion.HTTP_1_1, second.bodyChannel, () -> order.add("100"));
            h.manager.continueResponse(second.channel, HttpVersion.HTTP_1_1, second.bodyChannel, () -> order.add("duplicate"));
            assertTrue(order.isEmpty());
            h.executor.runNext();
            assertEquals(List.of("/first"), order);
            h.manager.releaseSlot(first);
            assertEquals(List.of("/first"), order);
            h.executor.runNext();

            assertEquals(List.of("/first", "100", "/second"), order);
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    @Test
    public void runningHeadCanContinueWithoutAnotherWorkerAndOnlyOnce() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(1, ctx -> ctx.asyncStarted = true)) {
            RequestContext first = h.request(0, HttpVersion.HTTP_1_1, "/first", ByteBuf.EMPTY);

            assertTrue(h.manager.tryDispatch(first));
            h.executor.runNext();
            h.manager.continueResponse(first.channel, HttpVersion.HTTP_1_1, first.bodyChannel, () -> order.add("100"));
            h.manager.continueResponse(first.channel, HttpVersion.HTTP_1_1, first.bodyChannel, () -> order.add("duplicate"));

            assertEquals(List.of("100"), order);
            assertTrue(h.executor.tasks.isEmpty());
            h.manager.releaseSlot(first);
            h.manager.continueResponse(first.channel, HttpVersion.HTTP_1_1, first.bodyChannel, () -> order.add("late"));
            assertEquals(List.of("100"), order);
        }
    }

    @Test
    public void queuedContinueIsDiscardedOnRejectionOrConnectionClose() throws Exception {
        for (boolean close : new boolean[] { false, true }) {
            List<String> order = new ArrayList<>();
            try (Harness h = new Harness(2, ctx -> {
                order.add(ctx.httpRequest.uri());
                ctx.asyncStarted = true;
            })) {
                RequestContext first = h.request(0, HttpVersion.HTTP_1_1, "/first", ByteBuf.EMPTY);
                ByteBuf payload = ByteBuf.wrap(new byte[] { 1 });
                RequestContext second = h.request(0, HttpVersion.HTTP_1_1, "/second", payload);

                assertTrue(h.manager.tryDispatch(first));
                assertTrue(h.manager.tryDispatch(second));
                h.manager.continueResponse(second.channel, HttpVersion.HTTP_1_1, second.bodyChannel, () -> order.add("100"));
                h.executor.runNext();
                if (close) {
                    first.channel.closeNow();
                } else {
                    h.manager.rejectResponse(second.channel, HttpVersion.HTTP_1_1, second.bodyChannel, () -> order.add("417"));
                    h.manager.releaseSlot(first);
                    h.executor.runNext();
                }

                assertEquals(close ? List.of("/first") : List.of("/first", "417"), order);
                assertEquals(0, payload.refCnt());
                assertEquals(0, h.manager.getActiveCount());
            }
        }
    }

    @Test
    public void failedContinueReleasesMetadataBeforeTheWorkerEverReceivesIt() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(2, ctx -> order.add(ctx.httpRequest.uri()))) {
            RequestContext first = h.request(0, HttpVersion.HTTP_1_1, "/first", ByteBuf.EMPTY);
            RequestContext second = h.request(0, HttpVersion.HTTP_1_1, "/second", ByteBuf.EMPTY);
            ByteBuf header = ByteBuf.wrap(new byte[] { 'a', 'b' });
            ((DefaultHttpHeaders) second.httpHeaders).addHeader("X-Owned", StringView.request(header, 0, 2));
            header.release();

            assertEquals(1, header.refCnt());

            assertTrue(h.manager.tryDispatch(first));
            assertTrue(h.manager.tryDispatch(second));
            h.manager.continueResponse(second.channel, HttpVersion.HTTP_1_1, second.bodyChannel, () -> {
                throw new IllegalStateException("injected continue failure");
            });
            h.executor.runNext();
            h.executor.runNext();

            assertEquals(List.of("/first"), order);
            assertTrue(second.channel.isClose());
            assertEquals(0, h.manager.getActiveCount());
            assertEquals(0, header.refCnt(), "no worker owns this metadata after the failed interim response");
        }
    }

    @Test
    public void http1UsesOneWorkerAtATimeAndKeepsAdmissionOrder() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(20, ctx -> order.add(ctx.httpRequest.uri()))) {
            for (int i = 0; i < 20; i++) {
                assertTrue(h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/" + i, ByteBuf.EMPTY)));
            }
            assertEquals(20, h.manager.getActiveCount());
            for (int i = 0; i < 20; i++) {
                assertEquals(1, h.executor.tasks.size());
                h.executor.runNext();

                assertEquals("/" + i, order.get(i));
                assertEquals(19 - i, h.manager.getActiveCount());
            }
            assertTrue(h.executor.tasks.isEmpty());
        }
    }

    @Test
    public void asynchronousCompletionHoldsTheConnectionButNotAWorker() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(2, ctx -> {
            order.add(ctx.httpRequest.uri());
            ctx.asyncStarted = StringUtils.equals(ctx.httpRequest.uri(), "/first");
        })) {
            RequestContext first = h.request(0, HttpVersion.HTTP_1_1, "/first", ByteBuf.EMPTY);

            assertTrue(h.manager.tryDispatch(first));
            assertTrue(h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/second", ByteBuf.EMPTY)));
            h.executor.runNext();

            assertEquals(List.of("/first"), order);
            assertTrue(h.executor.tasks.isEmpty());
            assertEquals(2, h.manager.getActiveCount());
            h.manager.releaseSlot(first);
            h.manager.releaseSlot(first);
            assertEquals(1, h.executor.tasks.size());
            h.executor.runNext();

            assertEquals(List.of("/first", "/second"), order);
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    @Test
    public void earlyAsyncCompletionWaitsForTheOriginalWorkerToReturn() throws Exception {
        AtomicReference<Harness> ref = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();

        try (Harness h = new Harness(2, ctx -> {
            Harness current = ref.get();
            if (StringUtils.equals(ctx.httpRequest.uri(), "/first")) {
                current.manager.releaseSlot(ctx);
                current.manager.releaseSlot(ctx);
                try {
                    assertEquals(2, current.manager.getActiveCount());
                    assertTrue(current.executor.tasks.isEmpty());
                } catch (Throwable e) {
                    failure.set(e);
                }
                ctx.asyncStarted = true;
            }
        })) {
            ref.set(h);
            h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/first", ByteBuf.EMPTY));
            h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/second", ByteBuf.EMPTY));
            h.executor.runNext();

            assertNull(failure.get());
            assertEquals(1, h.manager.getActiveCount());
            h.executor.runNext();
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    @Test
    public void differentConnectionsAndHttp2StreamsRemainConcurrent() throws Exception {
        try (Harness h = new Harness(4, ctx -> {
        })) {
            h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/one", ByteBuf.EMPTY));
            h.manager.tryDispatch(h.request(1, HttpVersion.HTTP_1_1, "/two", ByteBuf.EMPTY));
            h.manager.tryDispatch(h.request(2, HttpVersion.HTTP_2_0, "/three", ByteBuf.EMPTY));
            h.manager.tryDispatch(h.request(2, HttpVersion.HTTP_2_0, "/four", ByteBuf.EMPTY));
            assertEquals(4, h.executor.tasks.size());
            while (!h.executor.tasks.isEmpty()) {
                h.executor.runNext();
            }
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    @Test
    public void queuedRequestsCountAgainstTheConfiguredAdmissionLimit() throws Exception {
        try (Harness h = new Harness(2, ctx -> {
        })) {
            assertTrue(h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/one", ByteBuf.EMPTY)));
            assertTrue(h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/two", ByteBuf.EMPTY)));
            RequestContext rejected = h.request(0, HttpVersion.HTTP_1_1, "/three", ByteBuf.EMPTY);
            assertFalse(h.manager.tryDispatch(rejected));
            rejected.bodyChannel.close();
            assertEquals(2, h.manager.getActiveCount());
            h.executor.runNext();
            h.executor.runNext();
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    @Test
    public void closeDiscardsQueuedBodiesAndDoesNotRunCancelledWork() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(2, ctx -> order.add(ctx.httpRequest.uri()))) {
            ByteBuf one = ByteBuf.wrap(new byte[] { 1 });
            ByteBuf two = ByteBuf.wrap(new byte[] { 2 });
            h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/one", one));
            h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/two", two));
            h.channels.get(0).closeNow();

            assertEquals(0, h.manager.getActiveCount());
            assertEquals(0, one.refCnt());
            assertEquals(0, two.refCnt());
            h.executor.runNext();
            assertTrue(order.isEmpty());
        }
    }

    @Test
    public void closeReleasesAnAsyncHeadAndLateCompletionCannotDoubleReleaseItsSlot() throws Exception {
        try (Harness h = new Harness(2, ctx -> ctx.asyncStarted = true)) {
            RequestContext first = h.request(0, HttpVersion.HTTP_1_1, "/one", ByteBuf.wrap(new byte[] { 1 }));
            ByteBuf body = ByteBuf.wrap(new byte[] { 2 });
            h.manager.tryDispatch(first);
            h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/two", body));
            h.executor.runNext();
            h.channels.get(0).closeNow();
            h.manager.releaseSlot(first);

            assertEquals(0, h.manager.getActiveCount());
            assertEquals(0, body.refCnt());
            assertTrue(h.executor.tasks.isEmpty());
        }
    }

    @Test
    public void queuedExecutorRejectionClosesAndReleasesThePendingConnection() throws Exception {
        try (Harness h = new Harness(2, ctx -> ctx.asyncStarted = true)) {
            RequestContext first = h.request(0, HttpVersion.HTTP_1_1, "/one", ByteBuf.EMPTY);
            ByteBuf body = ByteBuf.wrap(new byte[] { 2 });
            h.manager.tryDispatch(first);
            h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/two", body));
            h.executor.runNext();
            h.executor.reject = true;
            h.manager.releaseSlot(first);

            assertEquals(0, h.manager.getActiveCount());
            assertEquals(0, body.refCnt());
            assertTrue(h.channels.get(0).isClose());
        }
    }

    @Test
    public void initialExecutorRejectionLeavesOwnershipWithTheCaller() throws Exception {
        try (Harness h = new Harness(1, ctx -> {
        })) {
            h.executor.reject = true;
            ByteBuf body = ByteBuf.wrap(new byte[] { 1 });
            RequestContext rejected = h.request(0, HttpVersion.HTTP_1_1, "/one", body);
            assertFalse(h.manager.tryDispatch(rejected));
            assertEquals(0, h.manager.getActiveCount());
            assertEquals(1, body.refCnt());
            rejected.bodyChannel.close();
            assertEquals(0, body.refCnt());
        }
    }

    @Test
    public void rejectionWaitsForAcceptedRequestsAndStopsLaterAdmission() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(2, ctx -> order.add(ctx.httpRequest.uri()))) {
            h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/one", ByteBuf.EMPTY));
            h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/two", ByteBuf.EMPTY));
            ByteBuf body = ByteBuf.wrap(new byte[] { 3 });
            RequestContext rejected = h.request(0, HttpVersion.HTTP_1_1, "/three", body);
            assertFalse(h.manager.tryDispatch(rejected));
            h.manager.reject(rejected, () -> order.add("503"));

            assertEquals(0, body.refCnt());
            assertEquals(2, h.manager.getActiveCount());
            assertTrue(order.isEmpty());
            h.executor.runNext();
            RequestContext later = h.request(0, HttpVersion.HTTP_1_1, "/four", ByteBuf.EMPTY);
            assertFalse(h.manager.tryDispatch(later), "released capacity must not reopen this connection");
            h.manager.reject(later, () -> order.add("duplicate"));
            h.executor.runNext();

            assertEquals(List.of("/one", "/two", "503"), order);
            assertEquals(0, h.manager.getActiveCount());
            RequestContext after = h.request(0, HttpVersion.HTTP_1_1, "/five", ByteBuf.EMPTY);
            assertFalse(h.manager.tryDispatch(after));
            h.manager.reject(after, () -> order.add("duplicate"));

            assertEquals(List.of("/one", "/two", "503"), order);
            assertTrue(h.executor.tasks.isEmpty());
        }
    }

    @Test
    public void asyncCompletionRunsOneDeferredRejectionWithoutAWorkerSlot() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(1, ctx -> ctx.asyncStarted = true)) {
            RequestContext first = h.request(0, HttpVersion.HTTP_1_1, "/first", ByteBuf.EMPTY);
            h.manager.tryDispatch(first);
            h.executor.runNext();
            RequestContext rejected = h.request(0, HttpVersion.HTTP_1_1, "/second", ByteBuf.EMPTY);
            assertFalse(h.manager.tryDispatch(rejected));
            h.manager.reject(rejected, () -> order.add("503"));
            assertTrue(order.isEmpty());
            h.executor.reject = true;
            h.manager.releaseSlot(first);
            h.manager.releaseSlot(first);

            assertEquals(List.of("503"), order);
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    @Test
    public void connectionCloseCancelsItsDeferredRejectionAndQueuedWork() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(1, ctx -> order.add("accepted"))) {
            h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/one", ByteBuf.EMPTY));
            RequestContext rejected = h.request(0, HttpVersion.HTTP_1_1, "/two", ByteBuf.EMPTY);
            assertFalse(h.manager.tryDispatch(rejected));
            h.manager.reject(rejected, () -> order.add("503"));
            h.channels.get(0).closeNow();
            h.executor.runNext();

            assertTrue(order.isEmpty());
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    @Test
    public void rejectedHttp2StreamsAreIndependentAndDoNotPoisonAdmission() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(1, ctx -> order.add(ctx.httpRequest.uri()))) {
            h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_2_0, "/one", ByteBuf.EMPTY));
            for (int i = 0; i < 2; i++) {
                RequestContext rejected = h.request(0, HttpVersion.HTTP_2_0, "/rejected", ByteBuf.EMPTY);
                assertFalse(h.manager.tryDispatch(rejected));
                h.manager.reject(rejected, () -> order.add("503"));
            }
            assertEquals(List.of("503", "503"), order);
            h.executor.runNext();
            assertTrue(h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_2_0, "/next", ByteBuf.EMPTY)));
            h.executor.runNext();

            assertEquals(List.of("503", "503", "/one", "/next"), order);
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    @Test
    public void initialExecutorRejectionRunsWithoutResubmittingToTheExecutor() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(1, ctx -> fail("rejected work ran"))) {
            h.executor.reject = true;
            ByteBuf body = ByteBuf.wrap(new byte[] { 1 });
            RequestContext rejected = h.request(0, HttpVersion.HTTP_1_1, "/one", body);
            assertFalse(h.manager.tryDispatch(rejected));
            h.manager.reject(rejected, () -> order.add("503"));

            assertEquals(List.of("503"), order);
            assertEquals(0, body.refCnt());
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    @Test
    public void aNewConnectionCanRejectWhileAnotherConnectionOwnsTheLimit() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(1, ctx -> {
        })) {
            h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/one", ByteBuf.EMPTY));
            RequestContext rejected = h.request(1, HttpVersion.HTTP_1_1, "/two", ByteBuf.EMPTY);
            assertFalse(h.manager.tryDispatch(rejected));
            h.manager.reject(rejected, () -> order.add("503"));

            assertEquals(List.of("503"), order);
            assertEquals(1, h.manager.getActiveCount());
            h.channels.get(1).closeNow();
            h.executor.runNext();
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    @Test
    public void connectorRejectionCancelsFollowingAcceptedRequests() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(3, ctx -> {
            order.add(ctx.httpRequest.uri());
            ctx.asyncStarted = true;
        })) {
            RequestContext head = h.request(0, HttpVersion.HTTP_1_1, "/head", ByteBuf.EMPTY);
            RequestContext rejected = h.request(0, HttpVersion.HTTP_1_1, "/rejected", ByteBuf.wrap(new byte[] { 1 }));
            ByteBuf laterBody = ByteBuf.wrap(new byte[] { 2 });
            h.manager.tryDispatch(head);
            h.manager.tryDispatch(rejected);
            h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/later", laterBody));
            h.executor.runNext();
            h.manager.rejectResponse(head.channel, HttpVersion.HTTP_1_1, rejected.bodyChannel, () -> order.add("413"));

            assertEquals(0, laterBody.refCnt());
            assertEquals(2, h.manager.getActiveCount());
            h.manager.releaseSlot(head);
            h.executor.runNext();

            assertEquals(List.of("/head", "413"), order);
            assertEquals(0, h.manager.getActiveCount());
            assertTrue(h.executor.tasks.isEmpty());
        }
    }

    @Test
    public void connectorFailureOfHeadReplacesLaterAdmissionRejection() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(1, ctx -> ctx.asyncStarted = true)) {
            RequestContext head = h.request(0, HttpVersion.HTTP_1_1, "/head", ByteBuf.EMPTY);
            h.manager.tryDispatch(head);
            h.executor.runNext();
            RequestContext later = h.request(0, HttpVersion.HTTP_1_1, "/later", ByteBuf.EMPTY);
            assertFalse(h.manager.tryDispatch(later));
            h.manager.reject(later, () -> order.add("later-503"));
            h.manager.rejectResponse(head.channel, HttpVersion.HTTP_1_1, head.bodyChannel, () -> order.add("head-413"));
            assertEquals(List.of("head-413"), order);
            h.manager.releaseSlot(head);

            assertEquals(List.of("head-413"), order);
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    @Test
    public void connectorRejectsUnstartedHeadWithoutInvokingItsHandler() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(1, ctx -> order.add("unexpected handler"))) {
            RequestContext head = h.request(0, HttpVersion.HTTP_1_1, "/head", ByteBuf.EMPTY);
            h.manager.tryDispatch(head);
            h.manager.rejectResponse(head.channel, HttpVersion.HTTP_1_1, head.bodyChannel, () -> order.add("413"));
            h.executor.runNext();

            assertEquals(List.of("413"), order);
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    @Test
    public void earlierConnectorRejectionReplacesADeferredLaterOne() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(3, ctx -> ctx.asyncStarted = true)) {
            RequestContext head = h.request(0, HttpVersion.HTTP_1_1, "/head", ByteBuf.EMPTY);
            RequestContext second = h.request(0, HttpVersion.HTTP_1_1, "/second", ByteBuf.EMPTY);
            ByteBuf thirdBody = ByteBuf.wrap(new byte[] { 3 });
            RequestContext third = h.request(0, HttpVersion.HTTP_1_1, "/third", thirdBody);
            h.manager.tryDispatch(head);
            h.manager.tryDispatch(second);
            h.manager.tryDispatch(third);
            h.executor.runNext();
            h.manager.rejectResponse(head.channel, HttpVersion.HTTP_1_1, third.bodyChannel, () -> order.add("third"));
            h.manager.rejectResponse(head.channel, HttpVersion.HTTP_1_1, second.bodyChannel, () -> order.add("second"));
            assertEquals(0, thirdBody.refCnt());
            h.manager.releaseSlot(head);
            h.executor.runNext();

            assertEquals(List.of("second"), order);
            assertEquals(0, h.manager.getActiveCount());
            assertTrue(h.executor.tasks.isEmpty());
        }
    }

    @Test
    public void closeCancelsQueuedConnectorRejection() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(2, ctx -> ctx.asyncStarted = true)) {
            RequestContext head = h.request(0, HttpVersion.HTTP_1_1, "/head", ByteBuf.EMPTY);
            ByteBuf body = ByteBuf.wrap(new byte[] { 1 });
            RequestContext next = h.request(0, HttpVersion.HTTP_1_1, "/next", body);
            h.manager.tryDispatch(head);
            h.manager.tryDispatch(next);
            h.executor.runNext();
            h.manager.rejectResponse(head.channel, HttpVersion.HTTP_1_1, next.bodyChannel, () -> order.add("413"));
            head.channel.closeNow();
            h.manager.releaseSlot(head);

            assertTrue(order.isEmpty());
            assertTrue(h.executor.tasks.isEmpty());
            assertEquals(0, body.refCnt());
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    @Test
    public void rejectingHeadCannotScheduleItsSuccessorWhileWakingTheWorker() throws Exception {
        List<String> order = new ArrayList<>();
        try (Harness h = new Harness(2, ctx -> ctx.asyncStarted = true)) {
            RequestContext head = h.request(0, HttpVersion.HTTP_1_1, "/head", ByteBuf.EMPTY);
            h.manager.tryDispatch(head);
            h.manager.tryDispatch(h.request(0, HttpVersion.HTTP_1_1, "/next", ByteBuf.EMPTY));
            h.executor.runNext();
            h.manager.rejectResponse(head.channel, HttpVersion.HTTP_1_1, head.bodyChannel, () -> {
                h.manager.releaseSlot(head);
                order.add("413");
            });

            assertEquals(List.of("413"), order);
            assertTrue(h.executor.tasks.isEmpty());
            assertEquals(0, h.manager.getActiveCount());
        }
    }

    private static final class Harness implements AutoCloseable {
        private final NetManager         neta     = new NetManager();
        private final ManualExecutor     executor = new ManualExecutor();
        private final List<NetChannel>   channels = new ArrayList<>();
        private final List<ProtoContext> contexts = new ArrayList<>();
        private final RequestManager     manager;

        private Harness(int limit, RequestManager.RequestHandler handler) {
            manager = new RequestManager(ServerConfig.builder().executor(executor).maxConcurrentRequests(limit).build(), handler);
        }

        private RequestContext request(int connection, HttpVersion version, String uri, ByteBuf body) throws Exception {
            return request(connection, version, uri, new DefaultLastHttpContent(body));
        }

        private RequestContext request(int connection, HttpVersion version, String uri, HttpContent body) throws Exception {
            while (channels.size() <= connection) {
                AtomicReference<ProtoContext> context = new AtomicReference<>();
                NetChannel channel = neta.connectSync(new VrtSocketAddress(channels.size() + 1), init -> init.addLastDecoder("capture", new ProtoHandler<Object, Object>() {
                    @Override
                    public void onInit(String name, int size, ProtoContext ctx) {
                        context.set(ctx);
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                        return ProtoStatus.Next;
                    }
                }), VrtSoConfig.asServer());
                channels.add(channel);
                contexts.add(context.get());
            }
            NetChannel channel = channels.get(connection);
            ProtoContext context = contexts.get(connection);
            InternalBodyChannel bodyChannel = new InternalBodyChannel(4, BackpressureStrategy.FAST_FAIL, channel);
            assertTrue(bodyChannel.offer(body));
            return new RequestContext(new DefaultHttpRequest(version, HttpMethod.POST, uri), new DefaultHttpHeaders(), bodyChannel, new HttpResponseSink(context, version, -1, ResponseOutputLimits.DEFAULT), channel, context, false);
        }

        @Override
        public void close() throws Exception {
            neta.shutdown();
            executor.shutdownNow();
        }
    }

    private static final class ManualExecutor extends AbstractExecutorService {
        private final ArrayDeque<Runnable> tasks = new ArrayDeque<>();
        private       boolean              reject;

        @Override
        public void execute(Runnable command) {
            if (reject) {
                throw new RejectedExecutionException("test executor rejected submission");
            }
            tasks.addLast(command);
        }

        private void runNext() {
            tasks.removeFirst().run();
        }

        @Override
        public void shutdown() {
            reject = true;
        }

        @Override
        public List<Runnable> shutdownNow() {
            reject = true;
            List<Runnable> pending = new ArrayList<>(tasks);
            tasks.clear();
            return pending;
        }

        @Override
        public boolean isShutdown() {
            return reject;
        }

        @Override
        public boolean isTerminated() {
            return reject && tasks.isEmpty();
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return isTerminated();
        }
    }
}
