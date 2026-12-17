/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.tcp;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class TcpResourceTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeStopsBothDirectionsBeforeClosingTheSocket() throws Exception {
        try (Endpoint endpoint = new Endpoint()) {
            AtomicInteger closes = new AtomicInteger();
            TcpIoBuffer[] buffers = new TcpIoBuffer[2];
            TcpResource resource = endpoint.provider.register(() -> {
                for (TcpIoBuffer buffer : buffers) {
                    assertTrue(buffer.isClosed());
                    assertFalse(buffer.acquire());
                    assertEquals(0, buffer.beginIo());
                    assertNull(buffer.buffer);
                }
                closes.incrementAndGet();
            });
            buffers[0] = resource.newIoBuffer(ByteBuffer.allocate(16));
            buffers[1] = resource.newIoBuffer(ByteBuffer.allocate(16));
            resource.close();
            resource.close();
            assertEquals(1, closes.get());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closedSocketDoesNotFreeAnActiveCopyOrNativeCallback() throws Exception {
        try (Endpoint endpoint = new Endpoint()) {
            AtomicInteger closes = new AtomicInteger();
            TcpResource resource = endpoint.provider.register(closes::incrementAndGet);
            TcpIoBuffer copy = resource.newIoBuffer(ByteBuffer.allocateDirect(16));
            TcpIoBuffer nativeIo = resource.newIoBuffer(ByteBuffer.allocateDirect(16));
            assertTrue(copy.acquire());
            assertNotEquals(0, nativeIo.beginIo());
            try {
                resource.close();
                assertEquals(1, closes.get());
                assertTrue(copy.isClosed());
                assertTrue(nativeIo.isClosed());
                copy.buffer.putInt(17);
                nativeIo.buffer.putInt(23);

                assertTrue(nativeIo.completeIo());
                assertEquals(17, copy.buffer.getInt(0));
                assertEquals(23, nativeIo.buffer.getInt(0));
                assertFalse(copy.acquire());
                assertEquals(0, nativeIo.beginIo());
            } finally {
                copy.release();
                nativeIo.release();
                resource.close();
            }

            assertNull(copy.buffer);
            assertNull(nativeIo.buffer);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closingRejectsNewResourcesBeforeTheSocketCloseReturns() throws Exception {
        CountDownLatch closing = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        ExecutorService closer = Executors.newSingleThreadExecutor();

        try (Endpoint endpoint = new Endpoint()) {
            TcpResource resource = endpoint.provider.register(() -> {
                closing.countDown();
                try {
                    assertTrue(resume.await(5, TimeUnit.SECONDS), "socket close was not released");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            });
            TcpIoBuffer buffer = resource.newIoBuffer(ByteBuffer.allocate(16));
            java.util.concurrent.Future<?> closed = closer.submit(() -> {
                resource.close();
                return null;
            });

            try {
                assertTrue(closing.await(3, TimeUnit.SECONDS));
                assertTrue(buffer.isClosed());
                assertFalse(closed.isDone());
                try {
                    resource.retain();
                    fail("retained a closing resource");
                } catch (ClosedChannelException expected) {
                    assertNull(buffer.buffer);
                }
                try {
                    resource.newIoBuffer(ByteBuffer.allocate(16));
                    fail("registered a buffer while closing");
                } catch (ClosedChannelException expected) {
                    assertNull(buffer.buffer);
                }
            } finally {
                resume.countDown();
                closed.get(3, TimeUnit.SECONDS);
            }
        } finally {
            resume.countDown();
            closer.shutdownNow();
            assertTrue(closer.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void socketCloseFailureStillReleasesBuffersAndRejectsNewUsers() throws Exception {
        try (Endpoint endpoint = new Endpoint()) {
            IOException failure = new IOException("socket close failed");
            AtomicInteger closes = new AtomicInteger();
            TcpResource resource = endpoint.provider.register(() -> {
                closes.incrementAndGet();
                throw failure;
            });
            TcpIoBuffer buffer = resource.newIoBuffer(ByteBuffer.allocate(16));

            try {
                resource.close();
                fail("close failure was swallowed");
            } catch (IOException expected) {
                assertSame(failure, expected);
            }

            assertNull(buffer.buffer);
            assertFalse(buffer.acquire());
            resource.close();
            assertEquals(1, closes.get());
        }
    }

    private static final class Endpoint implements AutoCloseable {
        final NetManager  manager;
        final TcpProvider provider;

        private Endpoint() throws Exception {
            NetConfig config = new NetConfig();
            config.setIoThreads(1);
            config.setTaskThreads(1);
            this.manager = new NetManager(config);
            this.provider = new TcpProvider(this.manager);
        }

        @Override
        public void close() throws IOException {
            this.provider.shutdown();
            this.manager.shutdown();
        }
    }
}
