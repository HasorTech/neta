/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAdapter;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class NetChannelEncodedOrderTest {
    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentSendsKeepEncodingOrderWhenFirstOutputIsNotYetEnqueued() throws Exception {
        verifyOrder(false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void receiveGeneratedOutputCannotBeOvertakenByAnExternalSend() throws Exception {
        verifyOrder(true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void reentrantSendDuringBackpressureRecoveryCannotOvertakePriorOutput() throws Throwable {
        NetManager manager = new NetManager();
        try (ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(3000);
            NetChannel channel = manager.connectSync(server.getLocalSocketAddress(), ctx -> {
                ctx.addLast("record", new ProtoDuplex<ByteBuf, Integer, Integer, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<Integer> rcvDown, ProtoRcvQueue<Integer> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
                        if (isRcv) {
                            while (rcvUp.hasMore() && rcvDown.hasSlot()) {
                                ByteBuf input = rcvUp.peekMessage();
                                int value = input.readUInt8();
                                input.markReader();
                                if (input.readableBytes() == 0) {
                                    rcvUp.skipMessage(1);
                                }
                                rcvDown.offerMessage(value);
                                if (value == 1) {
                                    sndDown.offerMessage(ByteBuf.wrap(new byte[] { 1 }));
                                }
                            }
                        } else {
                            while (sndUp.hasMore() && sndDown.hasSlot()) {
                                sndDown.offerMessage(ByteBuf.wrap(new byte[] { sndUp.takeMessage().byteValue() }));
                            }
                        }
                        return ProtoStatus.Next;
                    }
                });
                ProtoConfig bounded = new ProtoConfig();
                bounded.setRcvSlotSize(1);
                ctx.addLastDecoder("application", bounded, (context, src, dst) -> {
                    while (src.hasMore()) {
                        if ((Integer) src.takeMessage() == 2) {
                            context.sendData(2);
                        }
                    }
                    return ProtoStatus.Next;
                });
            }, TcpProvider.newConfig());

            try (Socket peer = server.accept()) {
                peer.setSoTimeout(3000);
                // A single receive invocation creates one recovery pass with an older pending record.
                channel.notifyRcvSingle(ByteBuf.wrap(new byte[] { 1, 2 }));
                assertArrayEquals(new byte[] { 1, 2 }, peer.getInputStream().readNBytes(2));

                channel.close().get(3, TimeUnit.SECONDS);
            }
        } finally {
            manager.shutdown();
        }
    }

    private void verifyOrder(boolean receive) throws Exception {
        NetConfig config = new NetConfig();
        config.setIoThreads(1);
        config.setTaskThreads(2);
        NetManager manager = new NetManager(config);
        CountDownLatch staged = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch secondAttempt = new CountDownLatch(1);
        CountDownLatch secondReturned = new CountDownLatch(1);
        AtomicReference<Thread> firstOwner = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread first = null;
        Thread second = null;

        try (ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            server.setSoTimeout(3000);
            NetChannel channel = manager.connectSync(server.getLocalSocketAddress(), ctx -> {
                ctx.addLast("encode", new ProtoDuplex<ByteBuf, Object, Integer, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<Object> rcvDown, ProtoRcvQueue<Integer> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
                        while (sndDown.hasSlot() && (isRcv ? rcvUp.hasMore() : sndUp.hasMore())) {
                            int value;
                            if (isRcv) {
                                rcvUp.takeMessage().release();
                                value = 1;
                            } else {
                                value = sndUp.takeMessage();
                            }
                            ByteBuf output = ByteBuf.wrap(new byte[] { (byte) value });
                            if (value == 1) {
                                output = new ByteBufAdapter(output) {
                                    @Override
                                    public ByteBuf markWriter() {
                                        // Hold the first encoded record before it enters the transport send queue.
                                        firstOwner.set(Thread.currentThread());
                                        staged.countDown();
                                        try {
                                            assertTrue(release.await(5, TimeUnit.SECONDS), "first output was never released");
                                        } catch (InterruptedException e) {
                                            Thread.currentThread().interrupt();
                                            throw new AssertionError(e);
                                        }

                                        super.markWriter();
                                        return this;
                                    }
                                };
                            }
                            sndDown.offerMessage(output);
                        }
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());

            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                if (receive) {
                    peer.getOutputStream().write(1);
                    peer.getOutputStream().flush();
                } else {
                    first = new Thread(() -> send(channel, 1, failure), "first-encoded-send");
                    first.start();
                }
                assertTrue(staged.await(5, TimeUnit.SECONDS));

                second = new Thread(() -> {
                    secondAttempt.countDown();
                    try {
                        Future<?> sent = channel.sendData(2);
                        secondReturned.countDown();
                        sent.get(5, TimeUnit.SECONDS);
                    } catch (Throwable e) {
                        failure.compareAndSet(null, e);
                    }
                }, "second-encoded-send");
                second.start();
                assertTrue(secondAttempt.await(5, TimeUnit.SECONDS));
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                boolean observed = false;

                // The second send must have reached the first owner before we release that owner.
                while (System.nanoTime() < deadline) {
                    ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(second.getId());
                    boolean sendReturned = secondReturned.getCount() == 0;
                    if (sendReturned || (info != null && info.getThreadState() == Thread.State.BLOCKED && info.getLockOwnerId() == firstOwner.get().getId())) {
                        observed = true;
                        break;
                    }

                    Thread.sleep(1);
                }

                assertTrue(observed, "second send neither completed nor waited for the first");

                release.countDown();
                if (first != null) {
                    first.join(5000);
                    assertFalse(first.isAlive());
                }
                second.join(5000);

                assertFalse(second.isAlive());
                assertNull(failure.get());
                assertArrayEquals(new byte[] { 1, 2 }, peer.getInputStream().readNBytes(2), "encoded records were reordered before transport submission");

                channel.close().get(5, TimeUnit.SECONDS);
            }
        } finally {
            release.countDown();
            if (first != null) {
                first.join(5000);
            }
            if (second != null) {
                second.join(5000);
            }
            manager.shutdown();
        }
    }

    private static void send(NetChannel channel, int value, AtomicReference<Throwable> failure) {
        try {
            channel.sendData(value).get(5, TimeUnit.SECONDS);
        } catch (Throwable e) {
            failure.compareAndSet(null, e);
        }
    }
}
