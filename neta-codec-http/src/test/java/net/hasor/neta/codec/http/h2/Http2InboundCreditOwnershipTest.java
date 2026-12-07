/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.codec.http.HttpContent;
import net.hasor.neta.codec.http.HttpObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "server={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("roles")
public class Http2InboundCreditOwnershipTest extends Http2InboundFlowControlTestSupport {
    public Http2InboundCreditOwnershipTest(boolean server) {
        super(server);
    }

    @Test
    public void retainedContentDoesNotReturnCreditBeforeConsumption() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 4, true, null);
            List<HttpObject> received = receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[4]));

            try {
                assertEquals(1, received.size());

                List<Http2Frame> before = receiveAndOutBound(pipe);
                try {
                    assertEquals(0, credit(before, 1));
                    assertEquals(0, credit(before, 0));
                } finally {
                    free(before);
                }
                received.get(0).release();
                assertTrue(waitUntil(() -> !pipe.channelOutbound().isEmpty(), 1000));

                List<Http2Frame> after = receiveAndOutBound(pipe);
                try {
                    assertEquals(4, credit(after, 1));
                } finally {
                    free(after);
                }
                received.get(0).release();
                List<Http2Frame> repeated = receiveAndOutBound(pipe);
                try {
                    assertEquals(0, credit(repeated, 1));
                } finally {
                    free(repeated);
                }
            } finally {
                free(received);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void inPipelineReleasesReturnAccumulatedCreditAtTheWindowThreshold() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 8, true, null);
            AtomicInteger consumed = new AtomicInteger();
            pipe.channel().subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> {
                if (payload.getData() instanceof HttpContent content) {
                    content.release();
                    consumed.incrementAndGet();
                }
            });

            try {
                for (int released = 1; released <= 5; released++) {
                    receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[1]));
                    assertEquals(released, consumed.get());

                    // The virtual transport publishes a flushed frame on its writer thread.
                    if (released == 4) {
                        assertTrue(waitUntil(() -> !pipe.channelOutbound().isEmpty(), 1000));
                    }
                    List<Http2Frame> frames = receiveAndOutBound(pipe);
                    try {
                        assertEquals(released == 4 ? 4 : 0, credit(frames, 1));
                        assertEquals(0, credit(frames, 0));
                    } finally {
                        free(frames);
                    }
                }
            } finally {
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void offThreadReleaseDoesNotWaitForTheReceivingPipeline() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 4, true, null);
            List<HttpObject> received = receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[4]));
            ExecutorService consumer = Executors.newSingleThreadExecutor();

            try {
                ByteBuf payload = ((HttpContent) received.get(0)).content();
                synchronized (pipe.channel()) {
                    Future<?> released = consumer.submit(received.get(0)::release);
                    released.get(1, TimeUnit.SECONDS);

                    assertEquals(0, payload.refCnt());
                    assertTrue(pipe.channelOutbound().isEmpty());
                }
                assertTrue(waitUntil(() -> !pipe.channelOutbound().isEmpty(), 1000));

                List<Http2Frame> frames = receiveAndOutBound(pipe);
                try {
                    assertEquals(4, credit(frames, 1));
                } finally {
                    free(frames);
                }
            } finally {
                consumer.shutdownNow();
                assertTrue(consumer.awaitTermination(3, TimeUnit.SECONDS));
                free(received);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void offThreadTransferPreservesPayloadWithoutWaitingForThePipeline() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 4, true, null);
            List<HttpObject> received = receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[] { 1, 2, 3, 4 }));
            ExecutorService consumer = Executors.newSingleThreadExecutor();
            ByteBuf transferred = null;

            try {
                synchronized (pipe.channel()) {
                    Future<ByteBuf> result = consumer.submit(() -> ((HttpContent) received.get(0)).transferContent());
                    transferred = result.get(1, TimeUnit.SECONDS);

                    assertArrayEquals(new byte[] { 1, 2, 3, 4 }, transferred.asByteArray());
                    assertTrue(pipe.channelOutbound().isEmpty());
                }
                received.get(0).release();
                assertTrue(waitUntil(() -> !pipe.channelOutbound().isEmpty(), 1000));

                List<Http2Frame> frames = receiveAndOutBound(pipe);
                try {
                    assertEquals(4, credit(frames, 1));
                    assertEquals(1, transferred.refCnt());
                } finally {
                    free(frames);
                }
            } finally {
                consumer.shutdownNow();
                assertTrue(consumer.awaitTermination(3, TimeUnit.SECONDS));
                if (transferred != null) {
                    transferred.release();
                }
                free(received);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentConsumptionCoalescesStreamAndConnectionCredit() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 16384, true, null);
            List<HttpObject> received = new ArrayList<>();
            ExecutorService consumers = Executors.newFixedThreadPool(4);

            try {
                for (int i = 0; i < 4; i++) {
                    received.addAll(receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[4096]), Http2Frame.data(3, 0, new byte[4096])));
                }
                assertEquals(8, received.size());
                synchronized (pipe.channel()) {
                    List<Future<?>> releases = new ArrayList<>();
                    for (HttpObject content : received) {
                        releases.add(consumers.submit(content::release));
                    }
                    for (Future<?> release : releases) {
                        release.get(1, TimeUnit.SECONDS);
                    }
                    assertTrue(pipe.channelOutbound().isEmpty());
                }
                assertTrue(waitUntil(() -> pipe.channelOutbound().size() >= 3, 1000));

                List<Http2Frame> frames = receiveAndOutBound(pipe);
                try {
                    assertEquals(3, frames.size());
                    assertEquals(32768, credit(frames, 0));
                    assertEquals(16384, credit(frames, 1));
                    assertEquals(16384, credit(frames, 3));
                } finally {
                    free(frames);
                }
            } finally {
                consumers.shutdownNow();
                assertTrue(consumers.awaitTermination(3, TimeUnit.SECONDS));
                free(received);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void resettingAStreamBeforeCreditDeliveryRestoresOnlyConnectionCredit() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 32768, true, null);
            List<HttpObject> received = receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[16384]), Http2Frame.data(1, 0, new byte[16384]));
            ExecutorService consumer = Executors.newSingleThreadExecutor();

            try {
                synchronized (pipe.channel()) {
                    consumer.submit(() -> free(received)).get(1, TimeUnit.SECONDS);
                    free(receiveAndIntBound(pipe, Http2Frame.rstStream(1, ByteBuffer.allocate(4).putInt((int) Http2ErrorCode.CANCEL).array())));
                    assertTrue(pipe.channelOutbound().isEmpty());
                }
                assertTrue(waitUntil(() -> !pipe.channelOutbound().isEmpty(), 1000));

                List<Http2Frame> frames = receiveAndOutBound(pipe);
                try {
                    assertEquals(32768, credit(frames, 0));
                    assertEquals(0, credit(frames, 1));
                    assertFalse(pipe.channel().isClose());
                } finally {
                    free(frames);
                }
            } finally {
                consumer.shutdownNow();
                assertTrue(consumer.awaitTermination(3, TimeUnit.SECONDS));
                free(received);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closingBeforeCreditDeliveryClearsPendingStreamReferences() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 4, true, null);
            List<HttpObject> received = receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[4]));
            Http2DecoderContent state = pipe.channel().findProtoContext(Http2DecoderContent.class);
            ExecutorService consumer = Executors.newSingleThreadExecutor();

            try {
                synchronized (pipe.channel()) {
                    consumer.submit(received.get(0)::release).get(1, TimeUnit.SECONDS);
                    assertTrue(pipe.channelOutbound().isEmpty());
                    pipe.channel().closeNow();

                    assertFalse(state.drainConsumedBytes());
                    assertNull(state.getStream(1));
                }
                assertTrue(pipe.channelOutbound().isEmpty());
            } finally {
                consumer.shutdownNow();
                assertTrue(consumer.awaitTermination(3, TimeUnit.SECONDS));
                free(received);
                pipe.channel().closeNow();
            }
        });
    }

    @Test
    public void transferContentReturnsCreditOnceAndPreservesPayload() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta, 4, true, null);
            List<HttpObject> received = receiveAndIntBound(pipe, Http2Frame.data(1, 0, new byte[] { 'a', 'b', 'c', 'd' }));
            ByteBuf transferred = null;

            try {
                transferred = ((HttpContent) received.get(0)).transferContent();
                received.get(0).release();
                assertTrue(waitUntil(() -> !pipe.channelOutbound().isEmpty(), 1000));

                List<Http2Frame> frames = receiveAndOutBound(pipe);
                try {
                    assertEquals(4, credit(frames, 1));
                    assertEquals("abcd", transferred.getString(0, 4, java.nio.charset.StandardCharsets.US_ASCII));
                } finally {
                    free(frames);
                }
            } finally {
                if (transferred != null) {
                    transferred.release();
                }
                free(received);
                pipe.channel().closeNow();
            }
        });
    }
}
