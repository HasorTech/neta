/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.security.MessageDigest;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;

public class TcpReadDeliveryTest extends TcpReadTestSupport {
    @Test
    public void echoTest() throws Throwable {
        // echo anything from remote
        AtomicInteger cnt = new AtomicInteger();
        int safePort = safePort();
        TcpSoConfig tcpConf = tcpConfig(2, 32);

        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        NetManager server = new NetManager(globalConf());
        NetListen listen = server.bind(address, ProtoHelper.standard().nextDecoder(new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) throws Throwable {
                while (src.hasMore()) {
                    context.sendData(src.takeMessage()); // echo
                    cnt.incrementAndGet();// packet ++
                }
                return ProtoStatus.Next;
            }
        }).build(), tcpConf);

        // client: send data to server
        Socket client = new Socket("127.0.0.1", safePort);
        OutputStream soOut = client.getOutputStream();
        byte[] sndBytes = "Hello\n".getBytes();
        soOut.write(sndBytes);
        soOut.flush();
        Thread.sleep(1000); // wait network transfer

        // client: read echo data
        byte[] rcvBytes = new byte[sndBytes.length];
        InputStream soIn = client.getInputStream();
        soIn.read(rcvBytes);

        // test result
        assert StringUtils.equals("Hello\n", new String(rcvBytes));
        server.shutdown();
    }

    @Test
    public void rcvBufSizeTest() throws Throwable {
        AtomicInteger cnt = new AtomicInteger();
        AtomicInteger receivedBytes = new AtomicInteger();
        Queue<ByteBuf> retained = new ConcurrentLinkedQueue<>();
        CompletableFuture<Void> inputFinished = new CompletableFuture<>();
        TcpSoConfig tcpConf = tcpConfig(2, 2);
        NetManager server = new NetManager(globalConf());
        ProtoHandler<ByteBuf, ByteBuf> receiver = new ProtoHandler<ByteBuf, ByteBuf>() {
            private boolean inputEnded;

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                while (src.hasMore()) {
                    ByteBuf data = src.takeMessage();
                    try {
                        retained.add(data.retain());
                        receivedBytes.addAndGet(data.readableBytes());
                        cnt.incrementAndGet();
                    } finally {
                        data.release();
                    }
                }
                if (this.inputEnded) {
                    inputFinished.complete(null);
                }
                return ProtoStatus.Next;
            }

            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() instanceof SoInputCloseEvent) {
                    this.inputEnded = true;
                }
                return true;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
                inputFinished.completeExceptionally(error);
                return ProtoStatus.Next;
            }
        };

        try {
            NetListen listen = server.bind(new InetSocketAddress("127.0.0.1", 0), ProtoHelper.standard().nextDecoder(receiver).build(), tcpConf);
            try (Socket client = new Socket("127.0.0.1", listen.getListenPort())) {
                client.getOutputStream().write(new byte[] { 1, 2, 3, 4, 5, 6 });
                client.getOutputStream().flush();
                client.shutdownOutput();
                inputFinished.get(5, TimeUnit.SECONDS);
            }

            org.junit.jupiter.api.Assertions.assertEquals(6, receivedBytes.get());
            org.junit.jupiter.api.Assertions.assertTrue(cnt.get() >= 3 && cnt.get() <= 6, "TCP reads need not align with a sender's writes");
            for (ByteBuf data : retained) {
                org.junit.jupiter.api.Assertions.assertTrue(data.readableBytes() > 0 && data.readableBytes() <= 2);
                org.junit.jupiter.api.Assertions.assertEquals(1, data.refCnt(), "only the retained application reference should remain");
            }
        } finally {
            try {
                server.shutdown();
            } finally {
                for (ByteBuf data : retained)
                    data.release();
            }
        }
    }

    @Test
    public void fullReceiveEntranceStopsReadsAndCloseReleasesTheQueuedBuffers() throws Throwable {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        long allocations = metric.totalActiveAllocations(), bytes = metric.totalActiveBytes();
        CompletableFuture<NetChannel> filled = new CompletableFuture<>();
        CompletableFuture<Throwable> error = new CompletableFuture<>();
        ProtoConfig protoConf = new ProtoConfig();
        protoConf.setRcvSlotSize(3);

        ProtoInitializer initializer = ProtoHelper.standard(protoConf).nextDecoder("L1", protoConf, (ProtoHandler<ByteBuf, ByteBuf>) (context, rcvUp, rcvDown) -> {
            while (rcvUp.hasMore() && rcvDown.hasSlot()) {
                rcvDown.offerMessage(rcvUp.takeMessage());
            }
            return ProtoStatus.Next;
        }).nextDecoder("L2", protoConf, (ProtoHandler<ByteBuf, ByteBuf>) (context, rcvUp, rcvDown) -> {
            if (rcvUp.queueSize() == protoConf.getRcvSlotSize()) {
                filled.complete((NetChannel) context.getChannel());
            }
            return ProtoStatus.Next;
        }).nextDecoder(new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
                error.complete(e);
                return ProtoStatus.Next;
            }
        }).build();

        TcpSoConfig config = TcpProvider.newConfig();
        config.setSwapRcvBuf(1);

        NetManager server = new NetManager();
        try {
            NetListen listen = server.bind(new InetSocketAddress("127.0.0.1", safePort()), initializer, config);
            try (Socket client = new Socket("127.0.0.1", listen.getListenPort())) {
                client.getOutputStream().write(new byte[32]);
                client.getOutputStream().flush();

                NetChannel channel = filled.get(3, TimeUnit.SECONDS);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (!channel.isReadBackpressured() && System.nanoTime() < deadline) {
                    Thread.sleep(1);
                }
                org.junit.jupiter.api.Assertions.assertTrue(channel.isReadBackpressured());
                Thread.sleep(150);
                org.junit.jupiter.api.Assertions.assertEquals(6, channel.getRcvBytes());
                org.junit.jupiter.api.Assertions.assertFalse(error.isDone());
                channel.closeNow();
            }
        } finally {
            server.shutdown();
        }

        org.junit.jupiter.api.Assertions.assertEquals(allocations, metric.totalActiveAllocations(), "queued TCP input remains allocated");
        org.junit.jupiter.api.Assertions.assertEquals(bytes, metric.totalActiveBytes(), "queued TCP input retains storage");
    }

    @Test
    public void rcvCounterTest() throws Throwable {
        byte[] sent = new byte[4096];
        for (int i = 0; i < sent.length; i++)
            sent[i] = (byte) (i * 37 + 19);
        byte[] expectedDigest = MessageDigest.getInstance("MD5").digest(sent);
        MessageDigest serverDigest = MessageDigest.getInstance("MD5");
        AtomicInteger receivedBytes = new AtomicInteger();
        Queue<ByteBuf> retained = new ConcurrentLinkedQueue<>();
        CompletableFuture<Void> inputFinished = new CompletableFuture<>();
        ProtoInitializer initializer = ProtoHelper.standard().nextDecoder(new ProtoHandler<ByteBuf, ByteBuf>() {
            private boolean inputEnded;

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                while (src.hasMore()) {
                    ByteBuf data = src.takeMessage();
                    try {
                        retained.add(data.retain());
                        byte[] bytes = new byte[data.readableBytes()];
                        data.readBytes(bytes);
                        receivedBytes.addAndGet(bytes.length);
                        serverDigest.update(bytes);
                    } finally {
                        data.release();
                    }
                }
                if (this.inputEnded) {
                    inputFinished.complete(null);
                }
                return ProtoStatus.Next;
            }

            @Override
            public boolean onEvent(ProtoContext context, SoEvent event) {
                if (event.getData() instanceof SoInputCloseEvent) {
                    this.inputEnded = true;
                }
                return true;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable error, ProtoExceptionHolder holder) {
                inputFinished.completeExceptionally(error);
                return ProtoStatus.Next;
            }
        }).build();
        NetManager server = new NetManager(globalConf());

        try {
            NetListen listen = server.bind(new InetSocketAddress("127.0.0.1", 0), initializer, tcpConfig(2, 30));
            try (Socket client = new Socket("127.0.0.1", listen.getListenPort())) {
                client.getOutputStream().write(sent);
                client.getOutputStream().flush();
                client.shutdownOutput();
                inputFinished.get(5, TimeUnit.SECONDS);
            }

            org.junit.jupiter.api.Assertions.assertEquals(sent.length, receivedBytes.get());
            org.junit.jupiter.api.Assertions.assertArrayEquals(expectedDigest, serverDigest.digest(), "digest must cover the complete ordered payload");
            org.junit.jupiter.api.Assertions.assertTrue(retained.size() >= (sent.length + 29) / 30);
            for (ByteBuf data : retained)
                org.junit.jupiter.api.Assertions.assertEquals(1, data.refCnt());
        } finally {
            try {
                server.shutdown();
            } finally {
                for (ByteBuf data : retained)
                    data.release();
            }
        }
    }
}
