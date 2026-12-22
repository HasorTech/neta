/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousSocketChannel;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class TcpSndCompletionHandlerTest {
    @Test
    public void lateCallbackAfterQueuePurgeLetsTheNextWriteStart() throws Exception {
        NetManager manager = new NetManager();
        SoContextService context = (SoContextService) manager.getContext();
        TcpProvider provider = new TcpProvider(manager);
        NetMonitor monitor = new NetMonitor();

        try (AsynchronousSocketChannel socket = AsynchronousSocketChannel.open()) {
            ControlledWrites transport = new ControlledWrites(socket, provider, context, monitor);
            TcpChannel channel = new TcpChannel(monitor, null, ctx -> {
            }, transport, context);

            try {
                ByteBuf original = ByteBuf.wrap(new byte[] { 1, 2, 3, 4 });
                Future<?> originalSend = WriteRetryTestHelper.onWorker(channel, () -> channel.sendData(original));
                assertEquals(1, transport.submissions);
                assertFalse(originalSend.isDone());

                IOException purged = new IOException("write queue purged");
                transport.pendingQueue.purge(purged);
                assertTrue(originalSend.isDone());
                assertSame(purged, originalSend.getCause());
                assertTrue(original.isFree());
                transport.completeWrite();

                ByteBuf next = ByteBuf.wrap(new byte[] { 5, 6, 7 });
                Future<?> nextSend = WriteRetryTestHelper.onWorker(channel, () -> channel.sendData(next));
                assertEquals(2, transport.submissions, "late completion stranded the writer flag");
                assertFalse(nextSend.isDone());
                transport.completeWrite();
                assertTrue(nextSend.isDone());
                assertNull(nextSend.getCause());
                assertTrue(next.isFree());
                assertEquals(0, channel.getPendingSendBytes());
            } finally {
                channel.closeNow();
                if (transport.pendingQueue != null) {
                    transport.completeWrite();
                }
                transport.writer.close();
            }
        } finally {
            provider.shutdown();
            manager.shutdown();
        }
    }

    @Test
    public void closeBetweenPeekAndPopDoesNotAbandonTheNextWrite() throws Exception {
        try (NetManager manager = new NetManager(); AsynchronousSocketChannel socket = AsynchronousSocketChannel.open()) {
            TcpProvider provider = new TcpProvider(manager);
            ControlledWrites transport = new ControlledWrites(socket, provider, (SoContextService) manager.getContext(), new NetMonitor());
            var peeked = new CompletableFuture<Void>();
            var purging = new CompletableFuture<Void>();
            SoSndContext queue = new SoSndContext() {
                @Override
                public SoSndData peekData() {
                    SoSndData head = super.peekData();
                    if (head != null && !head.hasReadable()) {
                        // The completion has seen A. Let close remove A before the writer tries to pop it.
                        peeked.complete(null);
                        purging.orTimeout(3, TimeUnit.SECONDS).join();
                    }
                    return head;
                }
            };

            var first = new BasicFuture<NetChannel>();
            var second = new BasicFuture<NetChannel>();
            ByteBuf a = ByteBuf.wrap(new byte[] { 1 });
            ByteBuf b = ByteBuf.wrap(new byte[] { 2 });
            SoSndData next = WriteRetryTestHelper.sendData(b, second);
            queue.offer(WriteRetryTestHelper.sendData(a, first));
            queue.offer(next);
            try {
                transport.writer.doWrite(queue);
                var callback = CompletableFuture.runAsync(transport::completeWrite);
                first.onFailed(done -> {
                    // Keep B queued until the late callback returns.
                    purging.complete(null);
                    callback.orTimeout(3, TimeUnit.SECONDS).join();
                });
                peeked.get(3, TimeUnit.SECONDS);
                transport.close();
                queue.purge(new SoCloseException("connection closed"));
                callback.get(3, TimeUnit.SECONDS);

                assertNotNull(first.getCause());
                assertNotNull(second.getCause(), "a late completion must not silently dequeue B");
                assertTrue(a.isFree());
                assertTrue(b.isFree());
                assertTrue(queue.isEmpty());
            } finally {
                purging.complete(null);
                queue.purge(null);
                next.failed(new SoCloseException("test cleanup"));
                transport.close();
                provider.shutdown();
            }
        }
    }

    private static final class ControlledWrites extends TcpAsyncChannel {
        private final TcpSndCompletionHandler writer;
        private       ByteBuffer              pendingBuffer;
        private       SoSndContext            pendingQueue;
        private       int                     submissions;

        private ControlledWrites(AsynchronousSocketChannel socket, TcpProvider provider, SoContextService context, NetMonitor monitor) throws IOException {
            super(11L, socket, context, null, TcpProvider.newConfig(), new TcpResource(provider, socket));
            this.writer = new TcpSndCompletionHandler(this, context, monitor);
        }

        @Override
        public void write(NetChannel channel, SoSndContext queue) {
            this.writer.doWrite(queue);
        }

        @Override
        public void write(ByteBuffer src, SoSndContext queue, TcpSndCompletionHandler handler, long timeout, TimeUnit unit) {
            assertSame(this.writer, handler);
            assertNull(this.pendingQueue, "overlapping writes reached the transport");
            this.pendingBuffer = src;
            this.pendingQueue = queue;
            this.submissions++;
        }

        private void completeWrite() {
            ByteBuffer written = this.pendingBuffer;
            SoSndContext queue = this.pendingQueue;
            this.pendingBuffer = null;
            this.pendingQueue = null;
            int bytes = written.remaining();
            written.position(written.limit());
            this.writer.completed(bytes, queue);
        }
    }
}
