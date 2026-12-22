/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "path={0},mixed={1},mark={2},error={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class NetChannelSendConversionTest {
    public static Collection<Object[]> modes() {
        List<Object[]> modes = new ArrayList<>();
        for (String path : new String[] { "send", "encoded", "receive", "close" }) {
            for (boolean mixed : new boolean[] { false, true }) {
                for (boolean mark : new boolean[] { false, true }) {
                    for (boolean error : new boolean[] { false, true })
                        modes.add(new Object[] { path, mixed, mark, error });
                }
            }
        }

        return modes;
    }

    private final String  path;
    private final boolean mixed;
    private final boolean mark;
    private final boolean error;

    public NetChannelSendConversionTest(String path, boolean mixed, boolean mark, boolean error) {
        this.path = path;
        this.mixed = mixed;
        this.mark = mark;
        this.error = error;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failedConversionReleasesItsEntireOutputBatchExactlyOnce() throws Throwable {
        verifyConversionFailure(false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void releaseFailureAndReentrantCloseStillReleaseTheRemainingOutput() throws Throwable {
        verifyConversionFailure(true);
    }

    private void verifyConversionFailure(boolean reentrantCleanup) throws Throwable {
        Throwable failure = this.error ? new AssertionError("injected conversion failure") : new IllegalStateException("injected conversion failure");
        ByteBuf prefix = ByteBuf.wrap(new byte[] { 1 });
        ByteBuf body = ByteBuf.wrap(new byte[] { 2 });
        ByteBuf suffix = ByteBuf.wrap(new byte[] { 3 });
        prefix.retain();
        body.retain();
        suffix.retain();
        AtomicReference<NetChannel> owner = new AtomicReference<>();
        AtomicReference<Future<?>> reentrantSend = new AtomicReference<>();
        AtomicInteger cleanupCalls = new AtomicInteger();
        ByteBuf first = reentrantCleanup ? new ByteBufProxy(prefix) {
            @Override
            public boolean release() {
                cleanupCalls.incrementAndGet();
                super.release();
                reentrantSend.set(owner.get().sendData(new byte[] { 7 }));
                owner.get().closeNow();
                throw new AssertionError("injected release failure");
            }
        } : prefix;
        ByteBuf faulty = new ByteBufProxy(body) {
            @Override
            public int readableBytes() {
                if (!mark) {
                    failWith(failure);
                }
                return super.readableBytes();
            }

            @Override
            public ByteBuf markWriter() {
                if (mark) {
                    failWith(failure);
                }
                super.markWriter();
                return this;
            }
        };
        Object[] parts = this.mixed ? new Object[] { new byte[] { 4 }, ByteBuffer.wrap(new byte[] { 5 }), first, faulty, suffix } : new Object[] { first, faulty, suffix };
        AtomicReference<Object[]> pending = new AtomicReference<>();
        try (CloseTaskProbe probe = new CloseTaskProbe(); ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(3000);
            NetChannel channel = probe.connectTcp(server.getLocalSocketAddress(), ctx -> {
                if (!StringUtils.equals(path, "receive") && !StringUtils.equals(path, "close")) {
                    return;
                }
                ctx.addLast("reply", new ProtoDuplex<ByteBuf, Object, Object, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<Object> rcvDown, ProtoRcvQueue<Object> sndUp, ProtoSndQueue<Object> sndDown) {
                        while (rcvUp.hasMore())
                            rcvUp.takeMessage().release();
                        Object[] output = pending.getAndSet(null);
                        if (output != null) {
                            for (Object item : output)
                                sndDown.offerMessage(item);
                        }
                        return ProtoStatus.Next;
                    }
                });
            });
            owner.set(channel);
            try (Socket peer = server.accept()) {
                if (StringUtils.equals(this.path, "receive")) {
                    pending.set(parts);
                    Throwable actual = assertThrows(Throwable.class, () -> channel.notifyRcv(new Object[] { ByteBuf.EMPTY }));
                    assertSame(failure, actual);
                } else if (StringUtils.equals(this.path, "close")) {
                    pending.set(parts);
                    // Finish this step on the caller thread, including release after a reentrant closeNow().
                    probe.start(channel).step();
                } else {
                    Future<?> result = StringUtils.equals(this.path, "encoded") ? channel.sendEncoded(parts) : channel.sendData(parts);
                    assertThrows(java.util.concurrent.ExecutionException.class, () -> result.get(3, TimeUnit.SECONDS));
                    assertSame(failure, result.getCause());
                }
                assertTrue(channel.wContext.isEmpty(), "failed conversion left transport output");
                assertFalse(channel.wContext.hasPendingData(), "failed conversion retained pending-send accounting");
                assertArrayEquals(new int[] { 1, 1, 1 }, new int[] { prefix.refCnt(), body.refCnt(), suffix.refCnt() }, "conversion did not release one reference per output element");
                assertTrue(channel.isClose(), "lost encoded output must close the connection");

                peer.setSoTimeout(3000);
                assertEquals(-1, peer.getInputStream().read(), "no later output may cross the failed batch");

                channel.closeNow();
                channel.close().get(3, TimeUnit.SECONDS);
                assertArrayEquals(new int[] { 1, 1, 1 }, new int[] { prefix.refCnt(), body.refCnt(), suffix.refCnt() }, "channel cleanup released converted output again");
                if (reentrantCleanup) {
                    assertEquals(1, cleanupCalls.get(), "cleanup callback must run once");
                    assertNotNull(reentrantSend.get());
                    assertInstanceOf(SoCloseException.class, reentrantSend.get().getCause(), "release callbacks must not admit another send");
                }
            }
        } finally {
            for (ByteBuf buffer : new ByteBuf[] { prefix, body, suffix }) {
                if (buffer.refCnt() > 0) {
                    buffer.release(buffer.refCnt());
                }
            }
        }
    }

    private static void failWith(Throwable failure) {
        if (failure instanceof Error) {
            throw (Error) failure;
        }
        throw (RuntimeException) failure;
    }
}
