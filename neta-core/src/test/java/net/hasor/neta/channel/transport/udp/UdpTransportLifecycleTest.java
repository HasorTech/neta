/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.udp;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.BindException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import com.sun.management.UnixOperatingSystemMXBean;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.WriteRetryTestHelper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIf;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class UdpTransportLifecycleTest {
    @Test
    void ephemeralListenerKeepsExclusivePortUntilClose() throws Exception {
        try (var server = new NetManager(); var other = new DatagramSocket(null)) {
            var config = UdpProvider.newConfig();
            config.setRcvPacketSize(2048);
            var listener = server.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, config);
            assertTrue(listener.getListenPort() > 0);
            other.setReuseAddress(true);
            var address = new InetSocketAddress("127.0.0.1", listener.getListenPort());
            assertThrows(BindException.class, () -> other.bind(address));
            listener.close().get(5, TimeUnit.SECONDS);
            assertEquals(address.getPort(), server.bind(address, ctx -> {
            }, config).getListenPort());
        }
    }

    @Test
    void rejectedReceiveSizeDoesNotLeakOwnedSocketOrSelector() throws Exception {
        var bean = ManagementFactory.getOperatingSystemMXBean();
        assumeTrue(bean instanceof UnixOperatingSystemMXBean);
        UnixOperatingSystemMXBean unix = (UnixOperatingSystemMXBean) bean;
        assertThrows(IllegalArgumentException.class, () -> UdpTransport.open(null, -1, this));
        long before = unix.getOpenFileDescriptorCount();

        // 反复触发创建失败，已打开的 UDP socket 和 selector 不得滞留。
        for (int attempt = 0; attempt < 20; attempt++) {
            assertThrows(IllegalArgumentException.class, () -> UdpTransport.open(null, -1, this));
        }
        assertTrue(unix.getOpenFileDescriptorCount() <= before + 1);
    }

    @Test
    void rejectedWrapLeavesBorrowedSocketOpen() throws Exception {
        try (DatagramChannel socket = DatagramChannel.open()) {
            assertThrows(IllegalArgumentException.class, () -> UdpTransport.wrap(1, socket, null, -1, this));
            assertTrue(socket.isOpen());
        }
    }

    @Test
    @Timeout(15)
    void closingConnectedClientReleasesOwnedTransport() throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (DatagramChannel socket = DatagramChannel.open(); DatagramSocket peer = new DatagramSocket(new InetSocketAddress("::1", 0))) {
            UdpSoConfig config = UdpProvider.newConfig();
            config.setRcvPacketSize(1024);
            UdpAsyncClientChannel owner = new UdpAsyncClientChannel(1, socket, context, peer.getLocalSocketAddress(), config);
            try {
                BasicFuture<NetChannel> connected = new BasicFuture<>();
                owner.connectTo(stack -> {
                }, connected);
                NetChannel channel = connected.get(3, TimeUnit.SECONDS);
                assertEquals(socket.getLocalAddress(), channel.getLocalAddr());
                // 应用通道关闭必须抵达拥有 socket/selector 的客户端对象，不能只关闭借用视图。
                channel.close().get(3, TimeUnit.SECONDS);

                assertFalse(socket.isOpen());
                assertFalse(owner.transport.isOpen());
            } finally {
                owner.close();
            }
        } finally {
            context.shutdown();
        }
    }

    @Test
    @Timeout(15)
    void failedClientInitializationReleasesOwnedTransport() throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (DatagramChannel socket = DatagramChannel.open(); DatagramSocket peer = new DatagramSocket(new InetSocketAddress("::1", 0))) {
            UdpSoConfig config = UdpProvider.newConfig();
            config.setRcvPacketSize(1024);
            UdpAsyncClientChannel owner = new UdpAsyncClientChannel(1, socket, context, peer.getLocalSocketAddress(), config);
            try {
                BasicFuture<NetChannel> connected = new BasicFuture<>();
                owner.connectTo(stack -> {
                    throw new IllegalStateException("initialization rejected");
                }, connected);

                assertThrows(ExecutionException.class, () -> connected.get(3, TimeUnit.SECONDS));
                assertFalse(socket.isOpen());
                assertFalse(owner.transport.isOpen());
            } finally {
                owner.close();
            }
        } finally {
            context.shutdown();
        }
    }

    @Test
    @Timeout(15)
    void batchedReadsResumeInOrderAfterSlowCallback() throws Exception {
        verifyBatch(false);
    }

    @Test
    @Timeout(15)
    @EnabledIf("net.hasor.neta.internal.natives.udp.UdpPacketInfoTest#nativeAvailable")
    void nativeBatchedReadsResumeInOrderAfterSlowCallback() throws Exception {
        verifyBatch(true);
    }

    private void verifyBatch(boolean packetInfo) throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(96);
        AtomicInteger sequence = new AtomicInteger();
        AtomicReference<Throwable> failure = new AtomicReference<>();

        // UDP can reorder packets before the socket read. Compare delivery with actual
        // I/O order, independently checking the complete set of sent payloads.
        var arrivals = new ConcurrentLinkedQueue<Integer>();
        boolean[] seen = new boolean[96];
        CountDownLatch firstBatch = new CountDownLatch(12);
        String host = packetInfo ? "::1" : "127.0.0.1";
        try (DatagramChannel socket = DatagramChannel.open(); //
             UdpTransport transport = new UdpTransport(socket, context, 1024, this) {
                 @Override
                 boolean receivePacket(Packet packet) throws IOException {
                     if (!super.receivePacket(packet)) {
                         return false;
                     }
                     arrivals.add(packet.data.hasRemaining() ? (int) packet.data.get(0) : -1);
                     firstBatch.countDown();
                     return true;
                 }
             }; //
             DatagramSocket sender = new DatagramSocket(new InetSocketAddress(host, 0))) {
            transport.bind(new InetSocketAddress(host, 0));
            if (packetInfo) {
                transport.enablePacketInfo();
            }
            for (int i = 0; i < 12; i++) {
                sender.send(new DatagramPacket(new byte[] { (byte) i }, 1, transport.boundAddress()));
            }
            transport.startAddressedReceiveLoop((local, remote, buffer) -> {
                try {
                    assertEquals(transport.boundAddress(), local);
                    int index = sequence.getAndIncrement();
                    if (index == 0) {
                        entered.countDown();
                        assertTrue(release.await(5, TimeUnit.SECONDS));
                    }
                    assertTrue(Thread.currentThread().getName().startsWith("Neta-Worker-"));
                    assertEquals(sender.getLocalSocketAddress(), remote);
                    int expected = arrivals.remove();
                    assertEquals(expected == -1 ? 0 : 1, buffer.remaining());
                    int id = expected == -1 ? 95 : buffer.get();
                    if (expected != -1) {
                        assertEquals(expected, id, "out-of-order delivery at " + index);
                        assertTrue(id >= 0 && id < 95);
                    }
                    assertFalse(seen[id], "duplicate datagram " + id);
                    seen[id] = true;
                } catch (Throwable problem) {
                    failure.compareAndSet(null, problem);
                } finally {
                    finished.countDown();
                }
            }, () -> false, () -> {
            }, failure::set);

            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertTrue(firstBatch.await(2, TimeUnit.SECONDS), "receive stalled behind a slow callback");
            for (int i = 12; i < 96; i++) {
                sender.send(new DatagramPacket(new byte[] { (byte) i }, i == 95 ? 0 : 1, transport.boundAddress()));
            }
            release.countDown();
            assertTrue(finished.await(5, TimeUnit.SECONDS));
            assertNull(failure.get());
            assertEquals(96, sequence.get());
            assertTrue(arrivals.isEmpty());
            for (int i = 0; i < seen.length; i++) {
                assertTrue(seen[i], "missing datagram " + i);
            }
        } finally {
            release.countDown();
            context.shutdown();
        }
    }

    @Test
    @Timeout(15)
    void closeDefersBufferReleaseUntilReceiveCallbackReturns() throws Exception {
        verifyCloseDuringReceive(false);
    }

    @Test
    @Timeout(15)
    @EnabledIf("net.hasor.neta.internal.natives.udp.UdpPacketInfoTest#nativeAvailable")
    void nativeCloseDefersBufferReleaseUntilReceiveCallbackReturns() throws Exception {
        verifyCloseDuringReceive(true);
    }

    private void verifyCloseDuringReceive(boolean packetInfo) throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        byte[] expected = new byte[] { 7, 19, 31, 43, 55, 67, 79, 91 };

        try (UdpTransport transport = UdpTransport.open(context, 1024, this); //
             DatagramSocket sender = new DatagramSocket(new InetSocketAddress("::1", 0))) {
            transport.bind(new InetSocketAddress("::1", 0));
            if (packetInfo) {
                transport.enablePacketInfo();
            }
            transport.startReceiveLoop((remote, buffer) -> {
                entered.countDown();
                try {
                    assertTrue(release.await(5, TimeUnit.SECONDS));
                    byte[] actual = new byte[buffer.remaining()];
                    buffer.get(actual);
                    assertArrayEquals(expected, actual);
                } catch (Throwable problem) {
                    failure.set(problem);
                } finally {
                    finished.countDown();
                }
            }, () -> false, closed::countDown, failure::set);
            for (int i = 0; i < 8; i++) {
                sender.send(new DatagramPacket(expected, expected.length, transport.boundAddress()));
            }
            assertTrue(entered.await(3, TimeUnit.SECONDS));

            // I/O 已关闭，但运行中的 callback 仍有权消费借入的数据。
            transport.close();
            transport.close();
            release.countDown();

            assertTrue(finished.await(3, TimeUnit.SECONDS));
            assertTrue(closed.await(3, TimeUnit.SECONDS));
            assertNull(failure.get());
        } finally {
            release.countDown();
            context.shutdown();
        }
    }
}
