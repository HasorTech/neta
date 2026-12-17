/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.pipeline;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "depth={0},ancestor={1},operation={2},recover={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class ProtoContextSendFailureTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (int depth = 0; depth <= 2; depth++) {
            for (boolean ancestor : new boolean[] { false, true }) {
                if (depth == 0 && ancestor) {
                    continue;
                }
                for (String operation : new String[] { "data", "encoded", "flush" }) {
                    for (boolean recover : new boolean[] { false, true })
                        result.add(new Object[] { depth, ancestor, operation, recover });
                }
            }
        }
        for (boolean recover : new boolean[] { false, true })
            result.add(new Object[] { 0, false, "channel", recover });

        return result;
    }

    private final int     depth;
    private final boolean ancestor;
    private final String  operation;
    private final boolean recover;

    public ProtoContextSendFailureTest(int depth, boolean ancestor, String operation, boolean recover) {
        this.depth = depth;
        this.ancestor = ancestor;
        this.operation = operation;
        this.recover = recover;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void completionReflectsResidualErrorWithoutLosingPublishedOutput() throws Exception {
        NetManager manager = new NetManager();
        RuntimeException failure = new IllegalArgumentException("deliberate encoder failure");
        LinkedBlockingQueue<Future<?>> results = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<ByteBuf> inputs = new LinkedBlockingQueue<>();
        AtomicBoolean failFlush = new AtomicBoolean();
        AtomicInteger recovered = new AtomicInteger();

        try (ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(5000);
            ProtoInitializer encoder = ctx -> {
                ctx.addLastEncoder("encode", new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                        if (failFlush.compareAndSet(true, false)) {
                            assertTrue(dst.offerMessage(ByteBuf.wrap(new byte[] { 7 })));
                            throw failure;
                        }

                        while (src.hasMore() && dst.hasSlot()) {
                            ByteBuf input = src.takeMessage();
                            int value;
                            try {
                                value = input.readUInt8();
                            } finally {
                                input.release();
                            }

                            assertTrue(dst.offerMessage(ByteBuf.wrap(new byte[] { (byte) (value == 0 ? 7 : value) })));
                            if (value == 0) {
                                throw failure;
                            }
                        }

                        return ProtoStatus.Next;
                    }

                    @Override
                    public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
                        assertSame(failure, error);
                        if (recover) {
                            recovered.incrementAndGet();
                            holder.clear();
                        }
                        return ProtoStatus.Next;
                    }
                });
            };
            ProtoInitializer leaf = ctx -> {
                if (!ancestor) {
                    encoder.config(ctx);
                }
                ctx.addLastDecoder("application", new ProtoHandler<ByteBuf, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            ByteBuf incoming = src.takeMessage();
                            int value;
                            try {
                                value = incoming.readUInt8();
                            } finally {
                                incoming.release();
                            }
                            if (value == 0 && StringUtils.equals(operation, "flush")) {
                                failFlush.set(true);
                                results.add(context.flush());
                            } else {
                                ByteBuf input = ByteBuf.wrap(new byte[] { (byte) value });
                                inputs.add(input);
                                results.add(StringUtils.equals(operation, "encoded") ? context.sendEncoded(input) : context.sendData(input));
                            }
                        }
                        return ProtoStatus.Next;
                    }
                });
            };
            NetChannel channel = manager.connectSync(server.getLocalSocketAddress(), ctx -> {
                if (ancestor) {
                    encoder.config(ctx);
                }
                configure(ctx, depth, leaf);
            }, TcpProvider.newConfig());

            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                if (StringUtils.equals(operation, "channel")) {
                    ByteBuf input = ByteBuf.wrap(new byte[] { 0 });
                    inputs.add(input);
                    results.add(channel.sendData(input));
                } else {
                    peer.getOutputStream().write(0);
                    peer.getOutputStream().flush();
                }
                Future<?> result = results.poll(5, TimeUnit.SECONDS);
                assertNotNull(result, "send callback did not return");
                assertEquals(7, peer.getInputStream().read(), "published prefix was lost");

                try {
                    result.get(5, TimeUnit.SECONDS);
                } catch (java.util.concurrent.ExecutionException expected) {
                    assertSame(failure, expected.getCause());
                }

                assertTrue(result.isDone());
                assertSame(recover ? null : failure, result.getCause());
                assertEquals(recover ? 1 : 0, recovered.get());
                peer.getOutputStream().write(9);
                peer.getOutputStream().flush();
                Future<?> next = results.poll(5, TimeUnit.SECONDS);
                assertNotNull(next);
                next.get(5, TimeUnit.SECONDS);

                assertEquals(9, peer.getInputStream().read());
                assertFalse(channel.isClose());
            }
        } finally {
            manager.shutdown();
            for (ByteBuf input : inputs)
                assertEquals(0, input.refCnt());
        }
    }

    private void configure(ProtoBuildContext ctx, int remaining, ProtoInitializer leaf) {
        if (remaining == 0) {
            leaf.config(ctx);
        } else {
            ctx.nextRouteAsStatic("route", "selected", routes -> {
                routes.branchByInitializer("selected", branch -> configure(branch, remaining - 1, leaf));
            });
        }
    }
}
