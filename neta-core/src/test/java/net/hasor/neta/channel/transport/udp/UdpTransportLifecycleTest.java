/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.udp;
import java.lang.management.ManagementFactory;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import com.sun.management.UnixOperatingSystemMXBean;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.WriteRetryTestHelper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class UdpTransportLifecycleTest {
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
    void closeDefersBufferReleaseUntilReceiveCallbackReturns() throws Exception {
        verifyCloseDuringReceive(false);
    }

    @Test
    @Timeout(15)
    @EnabledIfSystemProperty(named = "neta.test.udp.native", matches = "true")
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
            sender.send(new DatagramPacket(expected, expected.length, transport.getChannel().getLocalAddress()));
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
