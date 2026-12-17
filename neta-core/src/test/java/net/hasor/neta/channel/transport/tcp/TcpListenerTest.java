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
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.neta.channel.AbstractSoTest;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SoChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
public class TcpListenerTest extends AbstractSoTest {
    @Test
    public void ephemeralPortReportsActualBoundAddress() throws Exception {
        NetManager server = new NetManager();
        try {
            for (int index = 0; index < 4; index++) {
                NetListen listen = server.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                }, TcpProvider.newConfig());
                int port = listen.getListenPort();
                org.junit.jupiter.api.Assertions.assertTrue(port > 0, "listener returned the requested zero port");
                org.junit.jupiter.api.Assertions.assertEquals(new InetSocketAddress("127.0.0.1", port), listen.getLocalAddr());
                org.junit.jupiter.api.Assertions.assertSame(listen, server.findListen(port));
                CompletableFuture<Void> accepted = new CompletableFuture<>();
                listen.onAccept(channel -> accepted.complete(null));
                try (Socket client = new Socket()) {
                    client.connect(listen.getLocalAddr(), 3000);
                    accepted.get(3, TimeUnit.SECONDS);
                }
                listen.close().get(3, TimeUnit.SECONDS);

                org.junit.jupiter.api.Assertions.assertEquals(port, listen.getListenPort());
                org.junit.jupiter.api.Assertions.assertEquals(new InetSocketAddress("127.0.0.1", port), listen.getLocalAddr());
            }
        } finally {
            server.shutdown();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void acceptTest_1() throws Throwable {
        NetManager server = new NetManager(globalConf());
        try {
            NetListen listen = server.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, tcpConfig(2, 30));
            BlockingQueue<SoChannel<?>> accepted = new LinkedBlockingQueue<>();
            listen.onAccept(accepted::add);
            try (Socket client1 = new Socket("127.0.0.1", listen.getListenPort()); Socket client2 = new Socket("127.0.0.1", listen.getListenPort())) {
                SoChannel<?> channel1 = accepted.poll(3, TimeUnit.SECONDS);
                SoChannel<?> channel2 = accepted.poll(3, TimeUnit.SECONDS);
                org.junit.jupiter.api.Assertions.assertNotNull(channel1);
                org.junit.jupiter.api.Assertions.assertNotNull(channel2);

                listen.closeNow();
                org.junit.jupiter.api.Assertions.assertEquals(2, listen.getChannelCount());
                try (Socket ignored = new Socket("127.0.0.1", listen.getListenPort())) {
                    org.junit.jupiter.api.Assertions.fail("Closed listener accepted a connection");
                } catch (java.net.ConnectException expected) {
                    // The listening socket is closed; previously accepted connections remain usable.
                }

                client1.close();
                client2.close();
                finishHalfClosure(channel1);
                org.junit.jupiter.api.Assertions.assertEquals(1, listen.getChannelCount());
                finishHalfClosure(channel2);
                org.junit.jupiter.api.Assertions.assertEquals(0, listen.getChannelCount());
            }
        } finally {
            server.shutdown();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void suspendTest_1() throws Throwable {
        NetManager server = new NetManager(globalConf());
        try {
            NetListen listen = server.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, TcpProvider.newConfig());
            BlockingQueue<SoChannel<?>> accepted = new LinkedBlockingQueue<>();
            listen.onAccept(accepted::add);
            try (Socket client1 = new Socket("127.0.0.1", listen.getListenPort()); Socket client2 = new Socket("127.0.0.1", listen.getListenPort())) {
                SoChannel<?> channel1 = accepted.poll(3, TimeUnit.SECONDS);
                SoChannel<?> channel2 = accepted.poll(3, TimeUnit.SECONDS);
                org.junit.jupiter.api.Assertions.assertNotNull(channel1);
                org.junit.jupiter.api.Assertions.assertNotNull(channel2);

                listen.suspend();
                org.junit.jupiter.api.Assertions.assertEquals(2, listen.getChannelCount());
                try (Socket rejected = new Socket("127.0.0.1", listen.getListenPort())) {
                    rejected.setSoTimeout(3000);
                    org.junit.jupiter.api.Assertions.assertEquals(-1, rejected.getInputStream().read());
                }

                client1.close();
                client2.close();
                finishHalfClosure(channel1);
                org.junit.jupiter.api.Assertions.assertEquals(1, listen.getChannelCount());
                finishHalfClosure(channel2);
                org.junit.jupiter.api.Assertions.assertEquals(0, listen.getChannelCount());
            }
        } finally {
            server.shutdown();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void acceptListener_1() throws Throwable {
        NetManager server = new NetManager();
        try {
            NetListen listen1 = server.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, TcpProvider.newConfig());
            NetListen listen2 = server.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
            }, TcpProvider.newConfig());
            BlockingQueue<SoChannel<?>> accepted1 = new LinkedBlockingQueue<>();
            BlockingQueue<SoChannel<?>> accepted2 = new LinkedBlockingQueue<>();
            listen1.onAccept(accepted1::add);
            listen2.onAccept(accepted2::add);
            try (Socket client1 = new Socket("127.0.0.1", listen1.getListenPort()); Socket client2 = new Socket("127.0.0.1", listen2.getListenPort())) {
                SoChannel<?> channel1 = accepted1.poll(3, TimeUnit.SECONDS);
                SoChannel<?> channel2 = accepted2.poll(3, TimeUnit.SECONDS);
                org.junit.jupiter.api.Assertions.assertNotNull(channel1);
                org.junit.jupiter.api.Assertions.assertNotNull(channel2);
                org.junit.jupiter.api.Assertions.assertEquals(1, listen1.getChannelCount());
                org.junit.jupiter.api.Assertions.assertEquals(1, listen2.getChannelCount());

                client1.close();
                finishHalfClosure(channel1);

                org.junit.jupiter.api.Assertions.assertEquals(0, listen1.getChannelCount());
                org.junit.jupiter.api.Assertions.assertEquals(1, listen2.getChannelCount());

                client2.close();
                finishHalfClosure(channel2);

                org.junit.jupiter.api.Assertions.assertEquals(0, listen1.getChannelCount());
                org.junit.jupiter.api.Assertions.assertEquals(0, listen2.getChannelCount());
            }
        } finally {
            server.shutdown();
        }
    }

    private static void finishHalfClosure(SoChannel<?> channel) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!channel.isInputClosed() && System.nanoTime() < deadline)
            ThreadUtils.sleep(1);

        org.junit.jupiter.api.Assertions.assertTrue(channel.isHalfClosed(), "Peer FIN must leave the accepted connection half closed");
        org.junit.jupiter.api.Assertions.assertFalse(channel.isOutputClosed());
        CompletableFuture<Void> closed = new CompletableFuture<>();
        channel.onClose(ignored -> closed.complete(null));
        channel.shutdownOutput().get(3, TimeUnit.SECONDS);
        closed.get(3, TimeUnit.SECONDS);
    }

    @Test
    public void foundTest_1() throws Throwable {
        // start server
        TcpSoConfig tcpConf = tcpConfig(2, 30);
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", 0);
        NetManager server = new NetManager(globalConf());
        NetListen listen = server.bind(address, ctx -> {
        }, tcpConf);

        assert listen == server.findListen(listen.getListenPort());

        server.shutdown();
    }
}
