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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.cobble.RandomUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;

public class TcpWriteFailureTest extends AbstractSoTest {
    @Test
    public void sndTimeoutTest_01() throws Throwable {
        AtomicLong sndErrTime = new AtomicLong(0);
        ProtoInitializer initializer = ProtoHelper.standard().nextEncoder(new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                dst.offerMessage(src);
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
                if (e instanceof SoWriteTimeoutException) {
                    sndErrTime.set(System.currentTimeMillis());
                }
                return ProtoStatus.Next;
            }
        }).build();

        // start server
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", 0);
        TcpSoConfig tcpConf = tcpConfig(8, 30);
        // Keep the kernel send buffer smaller than the payload so a non-reading peer stalls writes.
        tcpConf.setSoSndBuf(4096);
        tcpConf.setSoWriteTimeoutMs(1);

        NetManager server = new NetManager(globalConf());
        SoContext context = server.getContext();
        NetListen listen = server.bind(address, initializer, tcpConf);

        // connect to server -> send data -> close
        // Set a tiny OS receive buffer BEFORE connecting so the TCP receive window is small;
        // this ensures back-pressure builds quickly and the 1 ms write-timeout fires reliably.
        Socket client = new Socket();
        client.setReceiveBufferSize(4096);
        client.connect(listen.getLocalAddr());
        listen.waitAnyAccept();

        // server close rcv channel keep output
        NetChannel channel = (NetChannel) context.findChannel(2);
        Future<?> future = channel.sendData(RandomUtils.nextBytes(1024 * 1024));

        while (!future.isDone()) {
            Thread.sleep(100);
        }

        assert future.getCause() instanceof SoWriteTimeoutException;
        assert channel.isClose();
        assert sndErrTime.get() > 0;

        server.shutdown();
    }

    @Test
    public void sndTimeoutTest_02() throws Throwable {
        AtomicLong sndErrTime = new AtomicLong(0);
        ProtoInitializer initializer = ProtoHelper.standard().nextDecoder(new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                dst.offerMessage(src);
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
                if (e instanceof SoWriteTimeoutException) {
                    sndErrTime.set(System.currentTimeMillis());
                }
                return ProtoStatus.Next;
            }
        }).build();

        // start server
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", 0);
        TcpSoConfig tcpConf = tcpConfig(8, 30);
        // Keep the kernel send buffer smaller than the payload so a non-reading peer stalls writes.
        tcpConf.setSoSndBuf(4096);
        tcpConf.setSoWriteTimeoutMs(1);

        NetManager server = new NetManager(globalConf());
        SoContext context = server.getContext();
        NetListen listen = server.bind(address, initializer, tcpConf);

        // connect to server -> send data -> close
        Socket client = new Socket();
        client.setReceiveBufferSize(4096);
        client.connect(listen.getLocalAddr());
        listen.waitAnyAccept();

        // server close rcv channel keep output
        NetChannel channel = (NetChannel) context.findChannel(2);
        Future<?> future = channel.sendData(RandomUtils.nextBytes(1024 * 1024));

        while (!future.isDone()) {
            Thread.sleep(100);
        }

        assert future.getCause() instanceof SoWriteTimeoutException;
        assert channel.isClose();
        assert sndErrTime.get() == 0;

        server.shutdown();
    }

    @Test
    public void sndThrowTest_01() throws Throwable {
        AtomicBoolean sndErr1 = new AtomicBoolean(false);
        ProtoInitializer initializer = ProtoHelper.standard().nextDecoder("D0", new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                dst.offerMessage(src.takeMessage(Math.min(src.queueSize(), dst.slotSize())));
                return ProtoStatus.Next;
            }
        }).nextEncoder("L1", new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                throw new IllegalStateException("L1 Throw");
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
                if (StringUtils.equals(e.getMessage(), "L1 Throw")) {
                    sndErr1.set(true);
                }
                throw new IllegalArgumentException(); //Additional exceptions,Cause connection closure.
            }
        }).build();

        // start server
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", 0);
        TcpSoConfig tcpConf = tcpConfig(2, 30);
        NetConfig netConfig = globalConf();
        netConfig.setPrintLog(false);

        NetManager server = new NetManager(netConfig);
        SoContext context = server.getContext();
        NetListen listen = server.bind(address, initializer, tcpConf);

        // client: connect to server
        Socket client = new Socket("127.0.0.1", listen.getListenPort());
        listen.waitAnyAccept();
        NetChannel channel = (NetChannel) context.findChannel(2);

        // client sends data, server receives it and pipeline rcv processing triggers encoder exception
        OutputStream soOut = client.getOutputStream();
        soOut.write(1);
        soOut.flush();
        ThreadUtils.sleep(500);

        assert channel == null || channel.isClose();
        assert sndErr1.get();

        server.shutdown();
    }

    @Test
    public void sndThrow_sendDataFailsFutureWithoutForceClose() throws Throwable {
        AtomicBoolean sndErr1 = new AtomicBoolean(false);
        ProtoInitializer initializer = ProtoHelper.standard().nextEncoder("L1", new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                throw new IllegalStateException("L1 Throw");
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
                sndErr1.set(e instanceof IllegalStateException && StringUtils.equals("L1 Throw", e.getMessage()));
                throw new IllegalArgumentException("L1 OnError Throw");
            }
        }).build();

        InetSocketAddress address = new InetSocketAddress("127.0.0.1", 0);
        TcpSoConfig tcpConf = tcpConfig(2, 30);
        NetConfig netConfig = globalConf();
        netConfig.setPrintLog(false);

        NetManager server = new NetManager(netConfig);
        SoContext context = server.getContext();
        NetListen listen = server.bind(address, initializer, tcpConf);

        Socket client = new Socket("127.0.0.1", listen.getListenPort());
        listen.waitAnyAccept();
        NetChannel channel = (NetChannel) context.findChannel(2);

        Future<?> future = channel.sendData(ByteBuf.wrap(new byte[] { 1 }));

        while (!future.isDone()) {
            ThreadUtils.sleep(50);
        }

        assert sndErr1.get();
        assert future.getCause() instanceof IllegalArgumentException;
        assert StringUtils.equals("L1 OnError Throw", future.getCause().getMessage());
        assert !channel.isClose();

        client.close();
        server.shutdown();
    }

    @Test
    public void sndThrow_sendDataRetainsBufferedMessageForNextSend() throws Throwable {
        AtomicBoolean sndErr1 = new AtomicBoolean(false);
        AtomicInteger sendAttempt = new AtomicInteger(0);
        ProtoInitializer initializer = ProtoHelper.standard().nextEncoder("L1", new ProtoHandler<ByteBuf, ByteBuf>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                if (sendAttempt.incrementAndGet() == 1) {
                    throw new IllegalStateException("L1 Throw");
                }

                dst.offerMessage(src.takeMessage(Math.min(src.queueSize(), dst.slotSize())));
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, Throwable e, ProtoExceptionHolder eh) {
                sndErr1.set(e instanceof IllegalStateException && StringUtils.equals("L1 Throw", e.getMessage()));
                throw new IllegalArgumentException("L1 OnError Throw");
            }
        }).build();

        InetSocketAddress address = new InetSocketAddress("127.0.0.1", 0);
        TcpSoConfig tcpConf = tcpConfig(4, 30);
        NetConfig netConfig = globalConf();
        netConfig.setPrintLog(false);

        NetManager server = new NetManager(netConfig);
        SoContext context = server.getContext();
        NetListen listen = server.bind(address, initializer, tcpConf);

        Socket client = new Socket("127.0.0.1", listen.getListenPort());
        listen.waitAnyAccept();
        NetChannel channel = (NetChannel) context.findChannel(2);

        Future<?> first = channel.sendData(ByteBuf.wrap(new byte[] { 1 }));

        while (!first.isDone()) {
            ThreadUtils.sleep(50);
        }

        assert sndErr1.get();
        assert first.getCause() instanceof IllegalArgumentException;
        assert !channel.isClose();

        Future<?> second = channel.sendData(ByteBuf.wrap(new byte[] { 2 }));
        while (!second.isDone()) {
            ThreadUtils.sleep(50);
        }

        assert second.getCause() == null;
        ThreadUtils.sleep(200);

        InputStream soIn = client.getInputStream();
        int available = soIn.available();
        byte[] rcvBytes = new byte[available];
        soIn.read(rcvBytes);

        assert available == 2;
        assert rcvBytes[0] == 1;
        assert rcvBytes[1] == 2;

        client.close();
        server.shutdown();
    }
}
