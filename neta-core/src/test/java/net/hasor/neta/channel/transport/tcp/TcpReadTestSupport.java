/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

abstract class TcpReadTestSupport extends AbstractSoTest {
    final void assertReadTimeout(boolean configured) throws Throwable {
        int timeoutMs = configured ? 100 : 500;
        CompletableFuture<NetChannel> accepted = new CompletableFuture<>();
        CompletableFuture<Long> timedOut = new CompletableFuture<>();
        ProtoInitializer initializer = ProtoHelper.standard().nextDecoder(new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public void onActive(ProtoContext context) {
                accepted.complete((NetChannel) context.getChannel());
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
                if (error instanceof SoReadTimeoutException) {
                    timedOut.complete(System.nanoTime());
                } else {
                    timedOut.completeExceptionally(error);
                }
                return ProtoStatus.Next;
            }
        }).build();

        TcpSoConfig config = TcpProvider.newConfig();
        if (configured) {
            config.setSoReadTimeoutMs(timeoutMs);
        }

        NetManager server = new NetManager();
        try {
            NetListen listen = server.bind(new InetSocketAddress("127.0.0.1", safePort()), initializer, config);
            try (Socket client = new Socket("127.0.0.1", listen.getListenPort())) {
                NetChannel channel = accepted.get(3, TimeUnit.SECONDS);
                long start = System.nanoTime();
                if (configured) {
                    channel.setReadTimeout();
                } else {
                    channel.setReadTimeout(timeoutMs, TimeUnit.MILLISECONDS);
                }
                // Delivery is asynchronous; verify the deadline separately from scheduling latency.
                long elapsed = timedOut.get(3, TimeUnit.SECONDS) - start;
                org.junit.jupiter.api.Assertions.assertTrue(elapsed >= TimeUnit.MILLISECONDS.toNanos(timeoutMs), "early read timeout after " + elapsed + " ns");
                System.out.println("Read timeout " + timeoutMs + " ms delivered after " + TimeUnit.NANOSECONDS.toMillis(elapsed) + " ms");
            }
        } finally {
            server.shutdown();
        }
    }

    final void assertWaitReceive(boolean configured) throws Throwable {
        int timeoutMs = configured ? 100 : 500;
        CompletableFuture<NetChannel> accepted = new CompletableFuture<>();
        CompletableFuture<Void> notified = new CompletableFuture<>();
        ProtoInitializer initializer = ProtoHelper.standard().nextDecoder(new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public void onActive(ProtoContext context) {
                accepted.complete((NetChannel) context.getChannel());
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context1, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
                if (e instanceof SoReadTimeoutException) {
                    notified.complete(null);
                    eh.clear();
                } else {
                    notified.completeExceptionally(e);
                }
                return ProtoStatus.Next;
            }
        }).build();

        TcpSoConfig config = TcpProvider.newConfig();
        if (configured) {
            config.setSoReadTimeoutMs(timeoutMs);
        }

        NetManager server = new NetManager();
        try {
            NetListen listen = server.bind(new InetSocketAddress("127.0.0.1", safePort()), initializer, config);
            try (Socket client = new Socket("127.0.0.1", listen.getListenPort())) {
                NetChannel channel = accepted.get(3, TimeUnit.SECONDS);
                long start = System.nanoTime();

                try {
                    if (configured) {
                        channel.waitReceive();
                    } else {
                        channel.waitReceive(timeoutMs, TimeUnit.MILLISECONDS);
                    }
                    org.junit.jupiter.api.Assertions.fail("waitReceive did not time out");
                } catch (SoReadTimeoutException expected) {
                    org.junit.jupiter.api.Assertions.assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(timeoutMs));
                }

                if (configured) {
                    notified.get(3, TimeUnit.SECONDS);
                } else {
                    org.junit.jupiter.api.Assertions.assertFalse(notified.isDone(), "waitReceive itself must not publish an idle event");
                }
            }
        } finally {
            server.shutdown();
        }
    }
}
