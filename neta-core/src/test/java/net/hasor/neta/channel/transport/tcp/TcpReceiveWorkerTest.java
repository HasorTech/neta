/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.tcp;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.*;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.udp.UdpTransport;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

class TcpReceiveWorkerTest {
    @Test
    @Timeout(15)
    void fullSubscriptionQueuePausesTcpAndDrainingResumesIt() throws Exception {
        NetConfig config = new NetConfig();
        config.setPendingEventLimit(1);
        config.setTaskThreads(2);
        try (NetManager manager = new NetManager(config)) {
            CompletableFuture<NetChannel> entered = new CompletableFuture<>();
            CompletableFuture<Void> resume = new CompletableFuture<>();
            BlockingQueue<String> delivered = new LinkedBlockingQueue<>();
            manager.subscribe(PlayLoad::isInbound, message -> {
                String line = (String) message.getData();
                if ("first".equals(line)) {
                    entered.complete((NetChannel) message.getSource());
                    resume.orTimeout(8, TimeUnit.SECONDS).join();
                }
                delivered.add(line);
            });
            NetListen listen = manager.bind(new InetSocketAddress("127.0.0.1", 0), stack -> stack.nextDecoder(new LineBasedFrameHandler(4096, true)).nextDuplex(new StringDuplex(StandardCharsets.UTF_8)), TcpProvider.newConfig());
            try (Socket peer = new Socket("127.0.0.1", listen.getListenPort())) {
                peer.getOutputStream().write("first\n".getBytes(StandardCharsets.UTF_8));
                NetChannel channel = entered.get(3, TimeUnit.SECONDS);
                try {
                    peer.getOutputStream().write("second\n".getBytes(StandardCharsets.UTF_8));
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                    while (!channel.isReadBackpressured() && System.nanoTime() < deadline) {
                        Thread.yield();
                    }
                    assertTrue(channel.isReadBackpressured());
                    peer.getOutputStream().write("third\n".getBytes(StandardCharsets.UTF_8));
                } finally {
                    resume.complete(null);
                }
                assertEquals("first", delivered.poll(3, TimeUnit.SECONDS));
                assertEquals("second", delivered.poll(3, TimeUnit.SECONDS));
                assertEquals("third", delivered.poll(3, TimeUnit.SECONDS));
                assertFalse(channel.isReadBackpressured());
                assertFalse(channel.isClose());
            }
        }
    }

    @Test
    @Timeout(15)
    void receiveWorkerRunsListenerOutsidePipelineAndEncodesReply() throws Exception {
        NetConfig config = new NetConfig();
        config.setTaskThreads(2);
        try (NetManager manager = new NetManager(config)) {
            BlockingQueue<String> stages = new LinkedBlockingQueue<>();
            CompletableFuture<Thread> decoder = new CompletableFuture<>();
            CompletableFuture<Thread> callback = new CompletableFuture<>();
            CompletableFuture<Thread> encoder = new CompletableFuture<>();
            StringDuplex codec = new StringDuplex(StandardCharsets.UTF_8);
            ProtoDuplex<ByteBuf, String, String, ByteBuf> trace = (ctx, inbound, src, dst, snd, out) -> {
                if (inbound && src.hasMore()) {
                    decoder.complete(Thread.currentThread());
                } else if (!inbound && snd.hasMore()) {
                    encoder.complete(Thread.currentThread());
                    stages.add("encode");
                }
                return codec.onMessage(ctx, inbound, src, dst, snd, out);
            };
            manager.subscribe(PlayLoad::isInbound, event -> {
                if (event.getData() instanceof String line) {
                    NetChannel channel = (NetChannel) event.getSource();
                    stages.add(NetChannel.isCurrentThreadInPipeline() || Thread.holdsLock(channel) ? "locked" : "callback");
                    callback.complete(Thread.currentThread());
                    channel.sendData("echo:" + line + "\n");
                }
            });
            manager.subscribe(PlayLoad::isInbound, event -> stages.add("second listener"));
            NetListen listen = manager.bind(new InetSocketAddress("127.0.0.1", 0), stack -> stack.nextDecoder(new LineBasedFrameHandler(4096, true)).nextDuplex(trace), TcpProvider.newConfig());
            try (Socket peer = new Socket("127.0.0.1", listen.getListenPort())) {
                peer.setSoTimeout(3000);
                peer.getOutputStream().write("abc\n".getBytes(StandardCharsets.UTF_8));
                assertEquals("callback", stages.poll(3, TimeUnit.SECONDS));
                assertEquals("encode", stages.poll(3, TimeUnit.SECONDS));
                assertEquals("second listener", stages.poll(3, TimeUnit.SECONDS));
                Thread worker = decoder.get(3, TimeUnit.SECONDS);
                assertTrue(worker.getName().startsWith("Neta-Worker-"));
                Thread listener = callback.get(3, TimeUnit.SECONDS);
                assertSame(worker, listener);
                assertSame(worker, encoder.get(3, TimeUnit.SECONDS));
                assertArrayEquals("echo:abc\n".getBytes(StandardCharsets.UTF_8), peer.getInputStream().readNBytes(9));
            }
        }
    }

    @Test
    @Timeout(15)
    void slowGlobalListenerDoesNotSerializeIndependentConnections() throws Exception {
        NetConfig config = new NetConfig();
        config.setTaskThreads(2);
        CompletableFuture<Void> resume = new CompletableFuture<>();
        CompletableFuture<Void> entered = new CompletableFuture<>();
        try (NetManager manager = new NetManager(config)) {
            manager.subscribe(PlayLoad::isInbound, event -> {
                if ("slow".equals(event.getData())) {
                    entered.complete(null);
                    resume.orTimeout(6, TimeUnit.SECONDS).join();
                } else if ("fast".equals(event.getData())) {
                    ((NetChannel) event.getSource()).sendData("ok");
                }
            });
            NetListen listen = manager.bind(new InetSocketAddress("127.0.0.1", 0), stack -> stack.nextDecoder(new LineBasedFrameHandler(4096, true)).nextDuplex(new StringDuplex(StandardCharsets.UTF_8)), TcpProvider.newConfig());
            try (Socket slow = new Socket("127.0.0.1", listen.getListenPort()); Socket fast = new Socket("127.0.0.1", listen.getListenPort())) {
                fast.setSoTimeout(3000);
                slow.getOutputStream().write("slow\n".getBytes(StandardCharsets.UTF_8));
                entered.get(3, TimeUnit.SECONDS);
                fast.getOutputStream().write("fast\n".getBytes(StandardCharsets.UTF_8));
                assertArrayEquals("ok".getBytes(StandardCharsets.UTF_8), fast.getInputStream().readNBytes(2));
            } finally {
                resume.complete(null);
            }
        }
    }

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
