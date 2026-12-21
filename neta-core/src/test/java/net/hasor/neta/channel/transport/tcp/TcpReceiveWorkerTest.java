/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.tcp;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.*;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.udp.UdpTransport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

class TcpReceiveWorkerTest {
    @Test
    @Timeout(15)
    void blockedDecoderLeavesOneIoThreadAvailableForOtherSockets() throws Exception {
        NetConfig config = new NetConfig();
        config.setIoThreads(1);
        config.setTaskThreads(2);
        NetManager manager = new NetManager(config);
        SoContextService service = (SoContextService) manager.getContext();
        CountDownLatch resume = new CountDownLatch(1);
        BlockingQueue<String> workers = new LinkedBlockingQueue<>();
        BlockingQueue<Integer> bytes = new LinkedBlockingQueue<>();
        CompletableFuture<String> datagram = new CompletableFuture<>();
        InetSocketAddress loopback = new InetSocketAddress("127.0.0.1", 0);
        try (UdpTransport udp = UdpTransport.open(service, 128, this); DatagramSocket sender = new DatagramSocket(loopback)) {
            udp.bind(loopback);
            udp.startReceiveLoop((remote, data) -> datagram.complete(Thread.currentThread().getName()), () -> false, () -> {
            }, datagram::completeExceptionally);
            NetListen listen = manager.bind(loopback, stack -> stack.addLastDecoder(new ProtoHandler<ByteBuf, Object>() {
                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<Object> dst) throws Exception {
                    while (src.hasMore()) {
                        ByteBuf data = src.takeMessage();
                        try {
                            workers.add(Thread.currentThread().getName());
                            if (!resume.await(5, TimeUnit.SECONDS)) {
                                throw new TimeoutException("decoder stalled");
                            }
                            while (data.readableBytes() > 0) {
                                bytes.add((int) data.readByte());
                            }
                        } finally {
                            data.release();
                        }
                    }
                    return ProtoStatus.Next;
                }
            }), TcpProvider.newConfig());
            try (Socket peer = new Socket("127.0.0.1", listen.getListenPort())) {
                peer.getOutputStream().write(1);
                String first = workers.poll(3, TimeUnit.SECONDS);
                assertNotNull(first);
                assertTrue(first.startsWith("Neta-Worker-"), first);
                peer.getOutputStream().write(2);
                peer.shutdownOutput();
                sender.send(new DatagramPacket(new byte[] { 1 }, 1, udp.getLocalAddress()));
                assertTrue(datagram.get(3, TimeUnit.SECONDS).startsWith("Neta-Worker-"));
                assertTrue(service.getIoExecutor().submit(NetChannel::isCurrentThreadInIoThread).get(3, TimeUnit.SECONDS));
                assertTrue(workers.isEmpty());
                resume.countDown();
                assertEquals(1, bytes.poll(3, TimeUnit.SECONDS));
                assertEquals(2, bytes.poll(3, TimeUnit.SECONDS));
            }
        } finally {
            resume.countDown();
            manager.shutdown();
        }
    }
}
