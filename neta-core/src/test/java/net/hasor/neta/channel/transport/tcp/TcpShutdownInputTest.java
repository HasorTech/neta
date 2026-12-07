/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.RandomUtils;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.cobble.function.Callable;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
public class TcpShutdownInputTest extends AbstractSoTest {

    // shutdownInput with accept.
    @Test
    public void rcvLocalShutdownInputTest_01() throws Throwable {
        AtomicBoolean rcvAnyThing = new AtomicBoolean();
        AtomicBoolean rcvError = new AtomicBoolean(false);
        ProtoInitializer initializer = ProtoHelper.standard().nextDecoder(new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public void onActive(ProtoContext context) {
                ((TcpChannel) context.getChannel()).shutdownInput();// shutdownInput with accept.
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown) {
                if (rcvUp.hasMore()) {
                    rcvAnyThing.set(true);
                }
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
                rcvError.set(e instanceof SoInputCloseException);
                return ProtoStatus.Next;
            }
        }).build();

        // start listen
        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        TcpSoConfig tcpConf = tcpConfig(8, 30);

        NetManager server = new NetManager(globalConf());
        NetListen listen = server.bind(address, initializer, tcpConf);

        // start client and snd data
        ThreadUtils.daemonThread(true, (Callable) () -> {
            Socket client = new Socket("127.0.0.1", safePort);
            OutputStream out = client.getOutputStream();
            out.write("Hello".getBytes());
            out.flush();
        });

        // inputShutdown
        listen.waitAnyAccept();
        TcpChannel channel = (TcpChannel) listen.findChannel(2);
        assert channel.isShutdownInput();
        assert !rcvAnyThing.get();
        assert !rcvError.get();

        // wait a monet
        ThreadUtils.sleep(500);
        assert !rcvAnyThing.get();
        assert !rcvError.get();

        server.shutdown();
    }

    // in onMessage shutdownInput using Decoder
    @Test
    public void rcvLocalShutdownInputTest_02() throws Throwable {
        AtomicInteger receivedBytes = new AtomicInteger();
        AtomicReference<Throwable> rcvError = new AtomicReference<>();
        Queue<ByteBuf> retained = new ConcurrentLinkedQueue<>();
        CompletableFuture<TcpChannel> accepted = new CompletableFuture<>();
        CompletableFuture<Void> received = new CompletableFuture<>();
        byte[] beforeShutdown = new byte[64];
        ProtoInitializer initializer = ProtoHelper.standard().nextDecoder(new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public void onActive(ProtoContext context) {
                accepted.complete((TcpChannel) context.getChannel());
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown) {
                while (rcvUp.hasMore()) {
                    ByteBuf data = rcvUp.takeMessage();
                    try {
                        retained.add(data.retain());
                        receivedBytes.addAndGet(data.readableBytes());
                    } finally {
                        data.release();
                    }
                }
                if (receivedBytes.get() >= beforeShutdown.length) {
                    ((TcpChannel) context.getChannel()).shutdownInput();
                    received.complete(null);
                }
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
                rcvError.set(e);
                received.completeExceptionally(e);
                return ProtoStatus.Next;
            }
        }).build();

        NetManager server = new NetManager(globalConf());

        try {
            NetListen listen = server.bind(new InetSocketAddress("127.0.0.1", 0), initializer, tcpConfig(8, 30));
            try (Socket client = new Socket("127.0.0.1", listen.getListenPort())) {
                client.setSoTimeout(5000);
                TcpChannel channel = accepted.get(5, TimeUnit.SECONDS);
                client.getOutputStream().write(beforeShutdown);
                client.getOutputStream().flush();
                received.get(5, TimeUnit.SECONDS);
                org.junit.jupiter.api.Assertions.assertTrue(channel.isShutdownInput());
                try {
                    client.getOutputStream().write(new byte[64]);
                    client.getOutputStream().flush();
                } catch (java.io.IOException expected) {
                    // The kernel can report peer input shutdown immediately or after draining writes.
                }
                byte[] afterShutdown = new byte[] { 9, 8, 7, 6 };
                channel.sendData(ByteBuf.wrap(afterShutdown)).get(5, TimeUnit.SECONDS);

                org.junit.jupiter.api.Assertions.assertArrayEquals(afterShutdown, client.getInputStream().readNBytes(afterShutdown.length), "input shutdown must preserve the output half");
                org.junit.jupiter.api.Assertions.assertEquals(beforeShutdown.length, receivedBytes.get());
                org.junit.jupiter.api.Assertions.assertTrue(rcvError.get() == null || rcvError.get() instanceof SoInputCloseException);
                org.junit.jupiter.api.Assertions.assertFalse(channel.isClose());
                for (ByteBuf data : retained)
                    org.junit.jupiter.api.Assertions.assertEquals(1, data.refCnt(), "only the observer reference remains");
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

    // in onMessage shutdownInput using Encoder
    @Test
    public void rcvLocalShutdownInputTest_03() throws Throwable {
        AtomicBoolean rcvAnyThing = new AtomicBoolean();
        AtomicBoolean rcvError = new AtomicBoolean(false);
        ProtoInitializer initializer = ProtoHelper.standard().nextEncoder(new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown) {
                while (rcvUp.hasMore()) {
                    ByteBuf data = rcvUp.takeMessage();
                    try {
                        if (rcvUp.hasMore()) {
                            rcvAnyThing.set(true);
                        }
                    } finally {
                        data.release();
                    }
                }
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
                rcvError.set(e instanceof SoInputCloseException);
                return ProtoStatus.Next;
            }
        }).build();

        // start listen
        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        TcpSoConfig tcpConf = tcpConfig(8, 30);

        NetManager server = new NetManager(globalConf());
        NetListen listen = server.bind(address, initializer, tcpConf);

        // start client
        Socket client = new Socket("127.0.0.1", safePort);
        whiteHole(client);
        ThreadUtils.sleep(300);

        //
        listen.waitAnyAccept();
        TcpChannel channel = (TcpChannel) listen.findChannel(2);
        channel.shutdownInput();
        assert channel.isShutdownInput();
        ThreadUtils.sleep(300);

        assert !rcvAnyThing.get();
        assert !rcvError.get();

        try {
            OutputStream out = client.getOutputStream();
            out.write(RandomUtils.nextBytes(4096));
            out.flush();
        } catch (Exception ignored) {
            // The peer may observe the local input shutdown now or after the kernel buffers drain.
        }
        ThreadUtils.sleep(100);
        assert !rcvAnyThing.get();
        assert !rcvError.get();

        server.shutdown();
    }

    // shutdownInput with api.
    //    @Test
    //    public void rcvLocalShutdownInputTest_04() throws Throwable {
    //        AtomicBoolean rcvAnyThing = new AtomicBoolean();
    //        AtomicBoolean rcvError = new AtomicBoolean(false);
    //        ProtoInitializer initializer = ctx -> {
    //            return ProtoHelper.builder().nextDecoder(new ProtoHandler<ByteBuf, ByteBuf>() {
    //                @Override
    //                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown) {
    //                    if (rcvUp.hasMore()) rcvAnyThing.set(true);
    //                    return ProtoStatus.Next;
    //                }
    //
    //                @Override
    //                public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
    //                    rcvError.set(e instanceof TcpInputCloseException);
    //                    return ProtoStatus.Next;
    //                }
    //            }).build();
    //        };
    //
    //        // start listen
    //        int safePort = safePort();
    //        TcpSoConfig tcpConf = tcpConfig(8, 30);
    //
    //        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
    //        NetManager server = new NetManager(globalConf());
    //        NetListen listen = server.listen(address, initializer, tcpConf);
    //
    //        // start client
    //        Socket client = new Socket("127.0.0.1", safePort);
    //        listen.waitAnyAccept();
    //
    //        TcpChannel channel = (TcpChannel) listen.findChannel(2);
    //        channel.shutdownInput();
    //        ThreadUtils.sleep(300);
    //        assert channel.isShutdownInput();
    //
    //        assert !rcvAnyThing.get();
    //        assert rcvError.get();
    //
    //        try {
    //            OutputStream out = client.getOutputStream();
    //            out.write(RandomUtils.nextBytes(4096 * 128));
    //            out.flush();
    //            assert false;
    //        } catch (Exception e) {
    //            System.out.println(e.getMessage());
    //            assert e.getMessage().contains("Broken pipe") || e.getMessage().contains("Connection refused");
    //        }
    //
    //        ThreadUtils.sleep(1000);
    //        assert !rcvAnyThing.get();
    //
    //        server.shutdown();
    //    }

    @Test
    public void rcvRemoteShutdownOutputTest_01() throws Throwable {
        // start server
        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        TcpSoConfig tcpConf = tcpConfig(8, 30);

        NetManager server = new NetManager(globalConf());
        NetListen listen = server.bind(address, ProtoHelper.standard().build(), tcpConf);

        // connect to server
        Socket client = new Socket("127.0.0.1", safePort);
        listen.waitAnyAccept();
        NetChannel channel = listen.findChannel(2);

        // The peer ends only its output; the server can still send a final response.
        client.shutdownOutput();
        assert !client.isClosed();

        ThreadUtils.sleep(300);
        assert channel.isHalfClosed();
        assert channel.isInputClosed();
        assert listen.findChannel(2) == channel;
        channel.shutdownOutput().get(3, java.util.concurrent.TimeUnit.SECONDS);
        assert client.getInputStream().read() == -1;
        channel.close().get(3, java.util.concurrent.TimeUnit.SECONDS);
        assert listen.findChannel(2) == null;

        server.shutdown();
    }
}
