/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.tcp;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class TcpReadIdleTest {
    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverKeepsReadingAfterRepeatedIdleNotifications() throws Exception {
        try (Endpoint endpoint = new Endpoint(100, false); Socket peer = endpoint.connect()) {
            NetChannel channel = endpoint.active.get(3, TimeUnit.SECONDS);
            assertNotNull(endpoint.idle.poll(3, TimeUnit.SECONDS));
            assertNotNull(endpoint.idle.poll(3, TimeUnit.SECONDS), "idle detection stopped after the first notification");
            assertFalse(channel.isClose());
            endpoint.exchange(peer, 17);
            assertNotNull(endpoint.idle.poll(3, TimeUnit.SECONDS));
            endpoint.exchange(peer, 29);
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientKeepsReadingAfterIdleNotification() throws Exception {
        try (ServerSocket server = new ServerSocket(0); Endpoint endpoint = new Endpoint(100, false)) {
            NetChannel channel = endpoint.manager.connectAsync(new InetSocketAddress("127.0.0.1", server.getLocalPort()), endpoint.initializer(), endpoint.config).get(3, TimeUnit.SECONDS);
            try (Socket peer = server.accept()) {
                assertNotNull(endpoint.idle.poll(3, TimeUnit.SECONDS));
                endpoint.exchange(peer, 43);
                assertFalse(channel.isClose());
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receivedBytesRestartTheIdlePeriod() throws Exception {
        try (Endpoint endpoint = new Endpoint(300, false); Socket peer = endpoint.connect()) {
            assertNotNull(endpoint.idle.poll(3, TimeUnit.SECONDS));
            Thread.sleep(150);
            endpoint.exchange(peer, 61);
            long receivedAt = endpoint.receivedAt.poll(3, TimeUnit.SECONDS);
            Long notifiedAt = endpoint.idle.poll(3, TimeUnit.SECONDS);
            assertNotNull(notifiedAt);
            assertTrue(notifiedAt - receivedAt >= TimeUnit.MILLISECONDS.toNanos(290), "notification used the old read deadline");
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void applicationCanCloseOnIdle() throws Exception {
        try (Endpoint endpoint = new Endpoint(100, true); Socket peer = endpoint.connect()) {
            peer.setSoTimeout(3000);
            assertNotNull(endpoint.idle.poll(3, TimeUnit.SECONDS));
            assertEquals(-1, peer.getInputStream().read());
            endpoint.idle.clear();
            assertNull(endpoint.idle.poll(350, TimeUnit.MILLISECONDS));
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void localInputShutdownStopsIdleNotificationsButKeepsOutput() throws Exception {
        try (Endpoint endpoint = new Endpoint(100, false); Socket peer = endpoint.connect()) {
            TcpChannel channel = (TcpChannel) endpoint.active.get(3, TimeUnit.SECONDS);
            assertNotNull(endpoint.idle.poll(3, TimeUnit.SECONDS));
            channel.shutdownInput();
            endpoint.inputClosed.get(3, TimeUnit.SECONDS);
            endpoint.idle.clear();
            assertNull(endpoint.idle.poll(350, TimeUnit.MILLISECONDS));
            channel.sendData(new byte[] { 71 }).get(3, TimeUnit.SECONDS);
            peer.setSoTimeout(3000);
            assertEquals(71, peer.getInputStream().read());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void disabledIdleDetectionStillReads() throws Exception {
        for (Integer timeout : new Integer[] { null, -1, 0 }) {
            try (Endpoint endpoint = new Endpoint(timeout, false); Socket peer = endpoint.connect()) {
                endpoint.active.get(3, TimeUnit.SECONDS);
                assertNull(endpoint.idle.poll(200, TimeUnit.MILLISECONDS));
                endpoint.exchange(peer, 83);
            }
        }
    }

    private static final class Endpoint implements AutoCloseable {
        private final Queue<Throwable>              errors      = new ConcurrentLinkedQueue<>();
        private final BlockingQueue<Long>           idle        = new LinkedBlockingQueue<>();
        private final BlockingQueue<Future<?>>      writes      = new LinkedBlockingQueue<>();
        private final BlockingQueue<Long>           receivedAt  = new LinkedBlockingQueue<>();
        private final CompletableFuture<NetChannel> active      = new CompletableFuture<>();
        private final CompletableFuture<Void>       inputClosed = new CompletableFuture<>();
        private final NetManager                    manager;
        private final TcpSoConfig                   config      = TcpProvider.newConfig();
        private final boolean                       closeOnIdle;

        private Endpoint(Integer timeout, boolean closeOnIdle) {
            this.closeOnIdle = closeOnIdle;
            this.config.setSoReadTimeoutMs(timeout);

            NetConfig netConfig = new NetConfig();
            netConfig.setIoThreads(1);
            netConfig.setTaskThreads(2);
            netConfig.setThreadFactory((loader, template) -> {
                AtomicInteger sequence = new AtomicInteger();
                return task -> {
                    Thread thread = new Thread(task, String.format(template, sequence.incrementAndGet()));
                    thread.setDaemon(true);
                    thread.setContextClassLoader(loader);
                    thread.setUncaughtExceptionHandler((failedThread, failure) -> this.errors.add(failure));
                    return thread;
                };
            });

            this.manager = new NetManager(netConfig);
        }

        private Socket connect() throws Exception {
            NetListen listener = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), this.initializer(), this.config);
            Socket peer = new Socket();

            try {
                peer.connect(new InetSocketAddress("127.0.0.1", listener.getListenPort()), 3000);
                return peer;
            } catch (Exception e) {
                peer.close();
                throw e;
            }
        }

        private ProtoInitializer initializer() {
            return ctx -> ctx.addLastDecoder(new ProtoHandler<ByteBuf, Object>() {
                @Override
                public void onActive(ProtoContext context) {
                    active.complete((NetChannel) context.getChannel());
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<Object> dst) {
                    while (src.hasMore()) {
                        ByteBuf bytes = src.takeMessage();
                        try {
                            receivedAt.offer(System.nanoTime());
                            byte[] echo = new byte[bytes.readableBytes()];
                            bytes.readBytes(echo);
                            writes.offer(context.sendData(echo));
                        } finally {
                            bytes.release();
                        }
                    }
                    return ProtoStatus.Next;
                }

                @Override
                public boolean onEvent(ProtoContext context, SoEvent event) {
                    if (event.getData() instanceof SoInputCloseEvent) {
                        inputClosed.complete(null);
                    }
                    return true;
                }

                @Override
                public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
                    if (error instanceof SoReadTimeoutException) {
                        idle.offer(System.nanoTime());
                        holder.clear();
                        if (closeOnIdle) {
                            context.getChannel().close();
                        }

                    } else {
                        errors.add(error);
                    }
                    return ProtoStatus.Next;
                }
            });
        }

        private void exchange(Socket peer, int value) throws Exception {
            peer.setSoTimeout(3000);
            peer.getOutputStream().write(value);
            peer.getOutputStream().flush();
            assertEquals(value, peer.getInputStream().read());
            // The peer may read the byte before the local write callback runs.
            Future<?> sent = this.writes.poll(3, TimeUnit.SECONDS);
            assertNotNull(sent);
            sent.get(3, TimeUnit.SECONDS);
        }

        @Override
        public void close() throws Exception {
            this.manager.shutdown();
            assertTrue(this.errors.isEmpty(), "background failures: " + this.errors);
        }
    }
}
