/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.sctp;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import com.sun.nio.sctp.MessageInfo;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
public class SctpListenTest extends AbstractSoTest {

    private boolean checkSupport() {
        try {
            com.sun.nio.sctp.SctpServerChannel.open().close();
            return true;
        } catch (Throwable e) {
            return false;
        }
    }

    @Test
    public void closingListenerDuringFirstFragmentStopsFurtherReads() throws Exception {
        assumeTrue(checkSupport());
        NetConfig config = globalConf();
        config.setTaskThreads(1);
        // A regression must not read freed direct memory while the test checks for a second receive.
        config.setBufAllocator(ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR);
        try (NetManager server = new NetManager(config); var peer = com.sun.nio.sctp.SctpChannel.open()) {
            SctpSoConfig sctp = SctpProvider.newConfig();
            sctp.setSwapRcvBuf(4);
            AtomicInteger fragments = new AtomicInteger();
            CompletableFuture<Boolean> complete = new CompletableFuture<>();
            CompletableFuture<byte[]> first = new CompletableFuture<>();
            var listening = new java.util.concurrent.atomic.AtomicReference<NetListen>();
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                ctx.addLastDecoder("close-on-first-fragment", (context, source, target) -> {
                    if (source.hasMore()) {
                        SctpMessage message = (SctpMessage) source.takeMessage();
                        try {
                            fragments.incrementAndGet();
                            listening.get().closeNow();
                            complete.complete(message.getInfo().isComplete());
                            first.complete(message.content().asByteArray());
                        } finally {
                            message.release();
                        }
                    }
                    return ProtoStatus.Next;
                });
            }, sctp);
            listening.set(listener);
            peer.connect(listener.getLocalAddr());
            peer.send(ByteBuffer.wrap(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 }), MessageInfo.createOutgoing(null, 0));
            assertArrayEquals(new byte[] { 1, 2, 3, 4 }, first.get(5, TimeUnit.SECONDS));
            assertFalse(complete.get(5, TimeUnit.SECONDS));
            // The only worker must leave readSocket before it can run this barrier.
            ((SoContextService) server.getContext()).submitSoTask(new SoDelayTask(0), listener).get(5, TimeUnit.SECONDS);
            assertEquals(1, fragments.get());
        }
    }

    @Test
    public void ephemeralPortReportsBoundAddress() throws Exception {
        assumeTrue(checkSupport());
        var address = new InetSocketAddress("127.0.0.1", 0);
        try (NetManager server = new NetManager(globalConf())) {
            NetListen listener = server.bind(address, ctx -> {
            }, SctpProvider.newConfig());
            InetSocketAddress bound = (InetSocketAddress) listener.getLocalAddr();
            assertEquals(address.getAddress(), bound.getAddress());
            assertTrue(bound.getPort() > 0);
            assertEquals(bound.getPort(), listener.getListenPort());
        }
    }

    @Test
    public void acceptTest_1() throws Throwable {
        if (!checkSupport()) {
            System.out.println("SCTP not supported on this platform, skip test.");
            return;
        }

        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        SctpSoConfig sctpConf = new SctpSoConfig();

        // server
        NetManager server = new NetManager(globalConf());
        NetListen listen = server.bind(address, ctx -> {
        }, sctpConf);

        // client
        NetManager client = new NetManager(globalConf());
        NetChannel clientChannel = client.connectSync(address, ctx -> {
        }, sctpConf);

        // wait connected
        listen.waitAnyAccept();
        while (true) {
            if (listen.getChannelCount() == 1) {
                break;
            } else {
                ThreadUtils.sleep(100);
            }
        }

        // close client
        clientChannel.close();
        while (true) {
            if (listen.getChannelCount() == 0) {
                break;
            } else {
                ThreadUtils.sleep(100);
            }
        }

        // close listen
        listen.closeNow();

        client.shutdown();
        server.shutdown();
    }

    @Test
    public void acceptTest_2() throws Throwable {
        if (!checkSupport()) {
            System.out.println("SCTP not supported on this platform, skip test.");
            return;
        }

        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        SctpSoConfig sctpConf = new SctpSoConfig();

        // server
        NetManager server = new NetManager(globalConf());
        NetListen listen = server.bind(address, ctx -> {
        }, sctpConf);

        // client 1 & 2
        NetManager client = new NetManager(globalConf());
        NetChannel clientChannel1 = client.connectSync(address, ctx -> {
        }, sctpConf);
        NetChannel clientChannel2 = client.connectSync(address, ctx -> {
        }, sctpConf);

        // wait connected
        listen.waitAnyAccept();
        while (true) {
            if (listen.getChannelCount() == 2) {
                break;
            } else {
                ThreadUtils.sleep(100);
            }
        }

        clientChannel1.close();
        while (true) {
            if (listen.getChannelCount() == 1) {
                break;
            } else {
                ThreadUtils.sleep(100);
            }
        }

        clientChannel2.close();
        while (true) {
            if (listen.getChannelCount() == 0) {
                break;
            } else {
                ThreadUtils.sleep(100);
            }
        }

        server.shutdown();
        client.shutdown();
    }
}
