/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.lang.ref.WeakReference;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetListen;
import net.hasor.nhttp.server.WebSocketSession;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Holds an unrelated channel while the watchdog visits it during idle eviction.
 * Open the target connection after the gate is active so the watchdog cannot inspect it.
 */
final class ServerWatchdogGate implements AutoCloseable {
    private final CountDownLatch          release  = new CountDownLatch(1);
    private final CompletableFuture<Void> finished = new CompletableFuture<>();
    private final AutoCloseable           peer;
    private final Thread                  gate;

    ServerWatchdogGate(NetListen listener) throws Exception {
        this(openIdleConnection(listener));
    }

    ServerWatchdogGate(NetChannel channel) throws Exception {
        this(new IdleConnection(channel, channel::closeNow));
    }

    private ServerWatchdogGate(IdleConnection connection) throws Exception {
        this.peer = connection.close;
        NetChannel parked = connection.channel;
        try {
            this.gate = new Thread(() -> {
                synchronized (parked) {
                    try {
                        assertTrue(this.release.await(18, TimeUnit.SECONDS), "watchdog gate expired");
                        this.finished.complete(null);
                    } catch (Throwable failure) {
                        this.finished.completeExceptionally(failure);
                    }
                }
            }, "watchdog-test-idle-connection");
            this.gate.setDaemon(true);
            this.gate.start();

            assertTrue(this.awaitWatchdogBlocked(), "watchdog did not reach the idle connection");
        } catch (Throwable failure) {
            try {
                this.close();
            } catch (Throwable cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    private static IdleConnection openIdleConnection(NetListen listener) throws Exception {
        Socket socket = new Socket();
        try {
            CompletableFuture<NetChannel> accepted = new CompletableFuture<>();
            listener.onAccept(channel -> accepted.complete((NetChannel) channel));
            socket.connect(new InetSocketAddress("127.0.0.1", listener.getListenPort()), 3000);
            return new IdleConnection(accepted.get(3, TimeUnit.SECONDS), socket);
        } catch (Exception | Error failure) {
            try {
                socket.close();
            } catch (Exception cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    private static final class IdleConnection {
        private final NetChannel channel;
        private final AutoCloseable close;

        private IdleConnection(NetChannel channel, AutoCloseable close) {
            this.channel = channel;
            this.close = close;
        }

        public NetChannel getChannel() {
            return this.channel;
        }

        public AutoCloseable getClose() {
            return this.close;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof IdleConnection other
                && java.util.Objects.equals(this.channel, other.channel)
                && java.util.Objects.equals(this.close, other.close);
        }

        @Override
        public int hashCode() {
            int hash = java.util.Objects.hashCode(this.channel);
            hash = 31 * hash + java.util.Objects.hashCode(this.close);
            return hash;
        }

        @Override
        public String toString() {
            return "IdleConnection[channel=" + this.channel + ", close=" + this.close + "]";
        }
    }

    void awaitReleased(WeakReference<WebSocketSession> session) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
        while (!session.refersTo(null) && System.nanoTime() < deadline) {
            System.gc();
            Thread.sleep(25);
        }

        assertTrue(this.watchdogBlocked(), "watchdog resumed before the session lifetime was checked");
        assertTrue(session.refersTo(null), "terminal WebSocket is still retained with the server and watchdog running");
    }

    private boolean awaitWatchdogBlocked() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
        while (System.nanoTime() < deadline) {
            if (this.watchdogBlocked()) {
                return true;
            }
            Thread.sleep(10);
        }
        return false;
    }

    private boolean watchdogBlocked() {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        for (ThreadInfo info : threads.getThreadInfo(threads.getAllThreadIds(), 24)) {
            // The thread must be blocked by the test gate.
            if (info != null && info.getThreadState() == Thread.State.BLOCKED && info.getLockOwnerId() == this.gate.getId() &&
                    // Confirm it is waiting inside idle eviction.
                    Arrays.stream(info.getStackTrace()).anyMatch(frame -> StringUtils.equals(frame.getMethodName(), "evictIdle"))) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void close() throws Exception {
        this.release.countDown();
        try {
            if (this.gate != null) {
                this.finished.get(3, TimeUnit.SECONDS);
            }
        } finally {
            this.peer.close();
        }
    }
}
